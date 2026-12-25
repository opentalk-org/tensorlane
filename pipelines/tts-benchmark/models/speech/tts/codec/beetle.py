"""Beetle: the flow-tts-beetle joint model, Polish and English. An AR model over text units
writes frame codes, a NAR flow renders them to Ming VAE latents. It clones the voice of a
reference recording, without its transcript: the prompt has one voice entry
`{1} voice: [EMB] [AUDIO]`, as in training.
"""

import json
from pathlib import Path
from typing import Literal

from ....audio.wav import decode_wav_bytes, encode_wav_bytes
from ....common.runtime import (
    GenerationLimitError,
    RefCache,
    autocast_ctx,
    gpu_inference_guard,
    resolve_device_dtype,
)
from .beetle_decode import (
    _collate_prompt_batch,
    _guided_batch,
    _render_nar_batched,
    _sample_rows,
)

_MAX_REF_CACHE = 64
_SUPPORTED_PRECISIONS = ("bf16", "fp16", "fp32")


class Beetle:
    """Stateful Beetle op: loads weights from `model_dir`, caches speaker conditioning on CPU,
    and runs batched AR + NAR inference across all utterances in a batch."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: Literal["bf16", "fp16", "fp32"] = "bf16",
        config_path: Path | None = None,
        vae_checkpoint: Path | None = None,
        jdc_checkpoint: Path | None = None,
        campplus_checkpoint: Path | None = None,
        tokenizer_path: Path | None = None,
        vocabulary_path: Path | None = None,
        reference_seconds: float = 15.0,
        max_frames: int | None = None,
        temperature: float | None = None,
        top_p: float | None = None,
        cfg_scale: float | None = None,
    ) -> None:
        if precision not in _SUPPORTED_PRECISIONS:
            raise ValueError(
                f"Beetle does not support precision {precision!r}; expected one of {_SUPPORTED_PRECISIONS}"
            )
        if temperature is not None and temperature <= 0:
            raise ValueError(f"temperature must be positive, got {temperature}")
        if top_p is not None and not (0.0 < top_p <= 1.0):
            raise ValueError(f"top_p must be in (0, 1], got {top_p}")
        self.model_dir = Path(model_dir)
        self.checkpoint = (
            Path(checkpoint) if checkpoint is not None else self.model_dir / "checkpoint.safetensors"
        )
        self.precision: Literal["bf16", "fp16", "fp32"] = precision
        self.config_path = Path(config_path) if config_path is not None else self.model_dir / "config.json"
        self.vae_checkpoint = (
            Path(vae_checkpoint) if vae_checkpoint is not None else self.model_dir / "vae.safetensors"
        )
        self.jdc_checkpoint = (
            Path(jdc_checkpoint) if jdc_checkpoint is not None else self.model_dir / "jdc.safetensors"
        )
        self.campplus_checkpoint = (
            Path(campplus_checkpoint) if campplus_checkpoint is not None else self.model_dir / "campplus.onnx"
        )
        self.tokenizer_path = (
            Path(tokenizer_path) if tokenizer_path is not None else self.model_dir / "tokenizer.json"
        )
        self.vocabulary_path = (
            Path(vocabulary_path) if vocabulary_path is not None else self.model_dir / "vocabulary.json"
        )
        self.reference_seconds = reference_seconds
        self.max_frames = max_frames
        self.temperature = temperature
        self.top_p = top_p
        self.cfg_scale = cfg_scale
        self._state = None
        self._ref_cache: RefCache[dict[str, object]] = RefCache(max_entries=_MAX_REF_CACHE)

    def _load(self) -> None:
        from types import SimpleNamespace

        from traintts.checkpoints import load_weights
        from traintts.data import decode_audio
        from traintts.modules.alignment import LogMel
        from traintts.modules.campplus import CAMPPlus
        from traintts.modules.ming_vae import VAE
        from traintts.modules.pitch import JDCNet
        from traintts.modules.tts import TTS
        from traintts.prompt import (
            lex_prompt,
            load_tokenizer,
            render_prompt,
            training_body,
        )
        from traintts.synthesize import encode_clips, voice_register

        device, dtype = resolve_device_dtype(self.precision)
        config = json.loads(self.config_path.read_text())
        model_config = config["model"]
        jdc = JDCNet(model_config["pitch"])
        load_weights(str(self.jdc_checkpoint), jdc, model_config["jdc"], "jdc")
        vae = VAE(model_config["vae"])
        load_weights(str(self.vae_checkpoint), vae, model_config["vae"], "ming_vae")
        vae = vae.to(dtype=dtype)
        frozen = {
            "jdc": jdc.to(device).eval().requires_grad_(False),
            "vae": vae.to(device).eval().requires_grad_(False),
            "logmel": LogMel(model_config["tts"]["alignment"]["mel"]).to(device).eval().requires_grad_(False),
        }
        model = TTS({name: model_config[name] for name in ("mmbert", "speller", "smollm2", "tts")})
        load_weights(str(self.checkpoint), model, model_config, "tts")
        # Cast main TTS weights on CPU before moving to GPU so VRAM never holds an fp32 copy.
        model = model.to(dtype=dtype).to(device).eval().requires_grad_(False)
        vocabulary = json.loads(self.vocabulary_path.read_text())
        self._state = SimpleNamespace(
            config=config,
            device=device,
            dtype=dtype,
            model=model,
            frozen=frozen,
            tokenizer=load_tokenizer(str(self.tokenizer_path)),
            vocabulary=vocabulary,
            campplus=CAMPPlus(str(self.campplus_checkpoint), 1),
            decode_audio=decode_audio,
            encode_clips=encode_clips,
            lex_prompt=lex_prompt,
            render_prompt=render_prompt,
            training_body=training_body,
            voice_register=voice_register,
        )

    def _compute_reference(self, ref_bytes: bytes) -> dict[str, object]:
        import torch

        assert self._state is not None
        samples, rate = decode_wav_bytes(ref_bytes)
        waveform = torch.from_numpy(samples.copy())[: round(self.reference_seconds * rate)]
        config = self._state.config
        rates = [config["vae_rate"], config["sample_rate"]]
        copies = self._state.decode_audio(waveform, rate, rates, config["frame_seconds"])
        register = self._state.voice_register(
            [copies[config["sample_rate"]]],
            self._state.frozen["jdc"],
            config,
            self._state.device,
        )
        clip = (copies[config["vae_rate"]].cpu(), config["vae_rate"])
        slot_frames, slot_codes, slot_latents = self._state.encode_clips(
            [clip], self._state.frozen, config, self._state.device
        )
        return {
            "frames": slot_frames[0],
            "codes": slot_codes[0].cpu(),
            "latents": slot_latents[0].cpu(),
            "speaker": self._state.campplus(waveform, rate).cpu(),
            "register": register.cpu() if hasattr(register, "cpu") else register,
        }

    def _reference(self, ref_bytes: bytes) -> dict[str, object]:
        return self._ref_cache.get_or_compute(ref_bytes, self._compute_reference)

    def __call__(
        self,
        text: list[str],
        language: list[str],
        reference_audio: list[bytes],
        seed: list[int],
    ) -> list[bytes]:
        if not (len(text) == len(language) == len(reference_audio) == len(seed)):
            raise ValueError(
                f"Mismatched batch lengths: text={len(text)}, language={len(language)}, "
                f"reference_audio={len(reference_audio)}, seed={len(seed)}"
            )
        if not text:
            return []
        if self._state is None:
            self._load()
        assert self._state is not None

        import torch
        from traintts.modules.tts import ar_step, depth_step, prefill

        st = self._state
        model = st.model
        device = st.device
        settings = dict(st.config["synthesis"])
        if self.max_frames is not None:
            settings["max_frames"] = self.max_frames
        if self.temperature is not None:
            settings["tau_codes"] = self.temperature
        if self.top_p is not None:
            settings["top_p"] = self.top_p
        if self.cfg_scale is not None:
            for key in ("advance_guidance", "code_guidance", "nar_guidance"):
                if key in settings and isinstance(settings[key], dict):
                    settings[key] = {k: self.cfg_scale for k in settings[key]}

        n = len(text)
        outputs: list[bytes | None] = [None] * n
        with gpu_inference_guard(device):
            refs = [self._reference(ref_bytes) for ref_bytes in reference_audio]
            lexed_all = []
            for item_text, item_lang, ref in zip(text, language, refs, strict=True):
                body, _ = st.training_body(item_text, [])
                prompt = st.render_prompt(None, None, [{"emb": True, "audio": True}], body)
                lexed_all.append(
                    st.lex_prompt(prompt, st.tokenizer, st.vocabulary, item_lang, [ref["frames"]])
                )
            ordered = sorted(range(n), key=lambda i: len(lexed_all[i]["ids"]))
            ord_lexed = [lexed_all[i] for i in ordered]
            ord_refs = [refs[i] for i in ordered]
            ar_generators = [torch.Generator(device=device).manual_seed(seed[i]) for i in ordered]
            # Separate per-row NAR generators guarantee NAR noise is independent of AR step counts.
            nar_generators = [torch.Generator().manual_seed(seed[i] + 1) for i in ordered]

            batch = _collate_prompt_batch(ord_lexed, ord_refs, model, device)
            r_len = batch["reference_voice"].shape[1]
            b_total = 4 * n
            ends = [len(lx["units"]) - 1 for lx in ord_lexed]
            dwell_cap = model.config["tts"]["dwell_frames"]
            levels = model.config["tts"]["levels"]
            max_frames = int(settings["max_frames"])
            tau_adv, tau_codes, top_p = (
                settings["tau_advance"],
                settings["tau_codes"],
                settings["top_p"],
            )
            adv_scales, code_scales = (
                settings["advance_guidance"],
                settings["code_guidance"],
            )

            cache = None
            try:
                with autocast_ctx(device, st.dtype):
                    prefix, cache = prefill(model, batch)
                    units = torch.bmm(batch["unit_weights"].to(prefix.dtype), prefix)
                    start_input = model.bridged(model.p_aud(model.start_codes))[None].expand(b_total, -1)
                    keys = torch.cat(
                        [
                            batch["prefix_keys"],
                            batch["prefix_keys"].new_zeros(b_total, r_len),
                        ],
                        dim=1,
                    )
                    p_pos = [0] * n
                    dwell = [0] * n
                    ended = [False] * n
                    generated = [0] * n
                    codes_all: list[list[torch.Tensor]] = [[] for _ in range(n)]
                    states_all: list[list[torch.Tensor]] = [[] for _ in range(n)]
                    frame_units_all: list[list[int]] = [[] for _ in range(n)]
                    prev_codes = None

                    for step_idx in range(max_frames):
                        if all(ended):
                            break
                        if prev_codes is None:
                            prev_emb = start_input
                        else:
                            prev_emb = model.bridged(
                                model.p_aud(model.code_sum(prev_codes))
                            ).repeat_interleave(4, dim=0)
                        p_rep = torch.tensor(p_pos, dtype=torch.long, device=device).repeat_interleave(4)
                        row_idx = torch.arange(b_total, device=device)
                        unit_emb = units[row_idx, p_rep]
                        dwell_rep = torch.tensor(
                            [min(d, dwell_cap) for d in dwell],
                            dtype=torch.long,
                            device=device,
                        ).repeat_interleave(4)
                        x = (prev_emb + unit_emb + model.dwell.weight[dwell_rep] + model.frame_type)[:, None]
                        positions = (batch["prefix_lengths"] + r_len + step_idx)[:, None]
                        h, cache = ar_step(model, x, cache, positions, keys)
                        keys = torch.cat([keys, keys.new_ones(b_total, 1)], dim=1)

                        adv_logits = _guided_batch(model.advance(h).view(n, 4, -1), adv_scales)
                        advances = _sample_rows(adv_logits, tau_adv, 1.0, ar_generators, ended).tolist()

                        chosen = torch.zeros(b_total, 0, dtype=torch.long, device=device)
                        for _ in range(levels):
                            c_logits = _guided_batch(depth_step(model, h, chosen).view(n, 4, -1), code_scales)
                            c_pick = _sample_rows(c_logits, tau_codes, top_p, ar_generators, ended)
                            chosen = torch.cat([chosen, c_pick.repeat_interleave(4)[:, None]], dim=1)
                        frame_codes = chosen[0::4]
                        prev_codes = frame_codes
                        h_cond = h[0::4]
                        for k in range(n):
                            if ended[k]:
                                continue
                            codes_all[k].append(frame_codes[k])
                            states_all[k].append(h_cond[k])
                            frame_units_all[k].append(p_pos[k])
                            generated[k] += 1
                            adv = min(int(advances[k]), ends[k] - p_pos[k])
                            if p_pos[k] + adv == ends[k]:
                                ended[k] = True
                            else:
                                p_pos[k] += adv
                                dwell[k] = 0 if adv else dwell[k] + 1

                    if not all(ended):
                        raise GenerationLimitError(
                            f"Beetle reached its generation limit of {max_frames} frames"
                        )

                    cond_cache = [(k[0::4], v[0::4]) for k, v in cache]
                    latents_list = _render_nar_batched(
                        model,
                        batch,
                        cond_cache,
                        codes_all,
                        states_all,
                        frame_units_all,
                        [lx["unit_speaker"] for lx in ord_lexed],
                        generated,
                        settings,
                        nar_generators,
                    )
                    vae = st.frozen["vae"]
                    vae_dtype = next(vae.parameters()).dtype
                    vae_rate = int(st.config["vae_rate"])
                    for k, orig_idx in enumerate(ordered):
                        audio, _ = vae.decoder.stream(latents_list[k][None].to(vae_dtype), None, True)
                        outputs[orig_idx] = encode_wav_bytes(audio[0].float(), vae_rate)
            finally:
                cache = None
        return [out for out in outputs if out is not None]
