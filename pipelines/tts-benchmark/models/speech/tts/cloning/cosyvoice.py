"""CosyVoice 3 (Fun-CosyVoice3-0.5B-2512): FunAudioLLM's 0.5B speech language model with a
flow-matching decoder, 24 kHz, Apache 2.0. Chinese, English, Japanese, Korean, German, Spanish,
French, Italian and Russian, no Polish. It clones the voice of a reference recording and its
transcript.

Batches all three neural stages across sentences: left-padded KV-cached Qwen2 LLM decoding with
per-row GPU RAS sampling, batched CFG Euler flow matching, and batched CausalHiFT vocoding.
"""

import tempfile
from pathlib import Path
from typing import Literal

from ....audio.wav import encode_wav_bytes
from ....common.runtime import (
    RefCache,
    autocast_ctx,
    gpu_inference_guard,
    resolve_device_dtype,
)
from ._inference.cosyvoice_flow import _flow_and_hift_batched
from .cosyvoice_sampling import _sample_ras_batched

SYSTEM_PROMPT = "You are a helpful assistant.<|endofprompt|>"
_MAX_SPK_CACHE = 64
_CHECK_EVERY = 8
_SILENT_TOKENS = frozenset({1, 2, 28, 29, 55, 248, 494, 2241, 2242, 2322, 2323})
_SUPPORTED_PRECISIONS: tuple[Literal["bf16", "fp16", "fp32"], ...] = (
    "bf16",
    "fp16",
    "fp32",
)
_SUPPORTED_LANGUAGES = ("zh", "en", "ja", "ko", "de", "es", "fr", "it", "ru")


class CosyVoice:
    """Stateful CosyVoice 3 op with batched LLM, batched CFM flow matching, and batched HiFT."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: Literal["bf16", "fp16", "fp32"] = "bf16",
        speed: float = 1.0,
        text_frontend: bool = True,
        sampling: int = 25,
        top_p: float = 0.8,
        win_size: int = 10,
        tau_r: float = 0.1,
        flow_steps: int = 10,
    ) -> None:
        if precision not in _SUPPORTED_PRECISIONS:
            raise ValueError(
                f"CosyVoice 3 does not support precision {precision!r}; "
                f"expected one of {_SUPPORTED_PRECISIONS}"
            )
        if speed <= 0:
            raise ValueError(f"speed must be > 0, got {speed}")
        if sampling < 1:
            raise ValueError(f"sampling (top_k) must be >= 1, got {sampling}")
        if not 0 < top_p <= 1.0:
            raise ValueError(f"top_p must be in (0, 1], got {top_p}")
        if flow_steps < 1:
            raise ValueError(f"flow_steps must be >= 1, got {flow_steps}")
        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision: Literal["bf16", "fp16", "fp32"] = precision
        self.speed = speed
        self.text_frontend = text_frontend
        self.sampling = sampling
        self.top_p = top_p
        self.win_size = win_size
        self.tau_r = tau_r
        self.flow_steps = flow_steps
        self._frontend = None
        self._llm = None
        self._flow = None
        self._hift = None
        self._sample_rate: int = 24000
        self._device = None
        self._dtype = None
        self._spk_cache: RefCache[dict[str, object]] = RefCache(max_entries=_MAX_SPK_CACHE)

    def _load(self) -> None:

        import torch
        from cosyvoice.cli.frontend import CosyVoiceFrontEnd
        from hyperpyyaml import load_hyperpyyaml

        device, dtype = resolve_device_dtype(self.precision)
        yaml_path = self.model_dir / "cosyvoice3.yaml"
        if not yaml_path.exists():
            raise FileNotFoundError(f"CosyVoice 3 config not found at {yaml_path}")
        with yaml_path.open("r") as f:
            configs = load_hyperpyyaml(
                f,
                overrides={"qwen_pretrain_path": str(self.model_dir / "CosyVoice-BlankEN")},
            )

        self._frontend = CosyVoiceFrontEnd(
            configs["get_tokenizer"],
            configs["feat_extractor"],
            str(self.model_dir / "campplus.onnx"),
            str(self.model_dir / "speech_tokenizer_v3.onnx"),
            str(self.model_dir / "spk2info.pt"),
            configs["allowed_special"],
        )
        self._sample_rate = int(configs["sample_rate"])

        llm = configs["llm"]
        llm_path = self.checkpoint if self.checkpoint is not None else self.model_dir / "llm.pt"
        llm.load_state_dict(
            torch.load(str(llm_path), map_location="cpu", weights_only=True),
            strict=True,
        )
        llm.to(dtype=dtype).to(device).eval()

        flow = configs["flow"]
        flow.load_state_dict(
            torch.load(str(self.model_dir / "flow.pt"), map_location="cpu", weights_only=True),
            strict=True,
        )
        flow.to(dtype=dtype).to(device).eval()

        hift = configs["hift"]
        hift_sd = {
            k.replace("generator.", ""): v
            for k, v in torch.load(
                str(self.model_dir / "hift.pt"), map_location="cpu", weights_only=True
            ).items()
        }
        hift.load_state_dict(hift_sd, strict=True)
        hift.to(device).eval()

        self._llm = llm
        self._flow = flow
        self._hift = hift
        self._device = device
        self._dtype = dtype

    def _speaker_info(self, ref_bytes: bytes, ref_text: str) -> dict[str, object]:
        def compute(data: bytes) -> dict[str, object]:
            assert self._frontend is not None
            with tempfile.TemporaryDirectory() as tmp_dir:
                wav_path = Path(tmp_dir, "ref.wav")
                wav_path.write_bytes(data)
                prompt_text = self._frontend.text_normalize(
                    SYSTEM_PROMPT + ref_text,
                    split=False,
                    text_frontend=self.text_frontend,
                )
                info = self._frontend.frontend_zero_shot(
                    "", prompt_text, str(wav_path), self._sample_rate, ""
                )
            info.pop("text", None)
            info.pop("text_len", None)
            return {k: (v.cpu() if hasattr(v, "cpu") else v) for k, v in info.items()}

        return self._spk_cache.get_or_compute(ref_bytes, compute, salt=ref_text)

    def _llm_generate_batched(self, items: list[dict], seeds: list[int]) -> list[list[int]]:
        import torch

        assert self._llm is not None
        llm = self._llm
        device, dtype = self._device, self._dtype
        b = len(items)
        sos_emb = llm.speech_embedding.weight[llm.sos].view(1, -1).to(device=device, dtype=dtype)
        task_emb = llm.speech_embedding.weight[llm.task_id].view(1, -1).to(device=device, dtype=dtype)

        prefixes = []
        min_lens: list[int] = []
        max_lens: list[int] = []
        for item in items:
            text_tok = item["text"].to(device)
            prompt_tok = item["prompt_text"].to(device)
            prompt_sp = item["llm_prompt_speech_token"].to(device)
            combined_text = torch.cat([prompt_tok, text_tok], dim=1)
            text_emb = llm.llm.model.model.embed_tokens(combined_text)[0].to(dtype=dtype)
            parts = [sos_emb, text_emb, task_emb]
            if prompt_sp.shape[1] > 0:
                parts.append(llm.speech_embedding(prompt_sp)[0].to(dtype=dtype))
            prefixes.append(torch.cat(parts, dim=0))
            t_len = int(text_tok.shape[1])
            min_lens.append(max(1, int(t_len * 2)))
            max_lens.append(max(2, int(t_len * 20)))

        # Left-pad prefixes so the last position is aligned across the batch.
        max_pref = max(p.shape[0] for p in prefixes)
        dim = prefixes[0].shape[1]
        inputs_embeds = torch.zeros((b, max_pref, dim), dtype=dtype, device=device)
        attn_mask = torch.zeros((b, max_pref), dtype=torch.long, device=device)
        for i, pref in enumerate(prefixes):
            plen = pref.shape[0]
            inputs_embeds[i, max_pref - plen :] = pref
            attn_mask[i, max_pref - plen :] = 1

        max_steps = max(max_lens)
        min_lens_t = torch.tensor(min_lens, dtype=torch.long, device=device)
        max_lens_t = torch.tensor(max_lens, dtype=torch.long, device=device)
        stop_start = llm.speech_token_size
        generators = [torch.Generator(device=device).manual_seed(s) for s in seeds]

        with autocast_ctx(device, dtype):
            out = llm.llm.model(
                inputs_embeds=inputs_embeds,
                attention_mask=attn_mask,
                use_cache=True,
                output_hidden_states=True,
                return_dict=True,
            )
            cache = out.past_key_values
            last_hidden = out.hidden_states[-1][:, -1]

            recent = torch.full((b, self.win_size), -1, dtype=torch.long, device=device)
            generated = torch.zeros((b, max_steps), dtype=torch.long, device=device)
            lengths = torch.zeros(b, dtype=torch.long, device=device)
            finished = torch.zeros(b, dtype=torch.bool, device=device)
            ones_col = torch.ones((b, 1), dtype=torch.long, device=device)

            for step in range(max_steps):
                logits = llm.llm_decoder(last_hidden).float()
                if step < max(min_lens):
                    ignore_eos = step < min_lens_t
                    logits[ignore_eos, stop_start:] = -float("inf")
                tok = _sample_ras_batched(logits, recent, generators, self.sampling, self.top_p, self.tau_r)
                is_stop = (tok >= stop_start) | (step >= max_lens_t)
                active = ~finished
                newly_done = active & is_stop
                lengths = torch.where(newly_done, step, lengths)
                finished = finished | is_stop
                safe_tok = tok.clamp(0, stop_start - 1)
                generated[:, step] = safe_tok
                if self.win_size > 0:
                    recent = torch.cat([recent[:, 1:], safe_tok.unsqueeze(-1)], dim=1)
                if (step + 1) % _CHECK_EVERY == 0 and bool(finished.all()):
                    break
                if step + 1 < max_steps:
                    step_emb = llm.speech_embedding(safe_tok).unsqueeze(1).to(dtype=dtype)
                    attn_mask = torch.cat([attn_mask, ones_col], dim=1)
                    out = llm.llm.model(
                        inputs_embeds=step_emb,
                        attention_mask=attn_mask,
                        use_cache=True,
                        past_key_values=cache,
                        output_hidden_states=True,
                        return_dict=True,
                    )
                    cache = out.past_key_values
                    last_hidden = out.hidden_states[-1][:, -1]

        lengths = torch.where(finished, lengths, max_lens_t)
        gen_cpu = generated.cpu().tolist()
        len_cpu = lengths.cpu().tolist()
        results: list[list[int]] = []
        for row_toks, row_len in zip(gen_cpu, len_cpu, strict=True):
            filtered_toks: list[int] = []
            silent_run = 0
            for t in row_toks[:row_len]:
                if t in _SILENT_TOKENS:
                    silent_run += 1
                    if silent_run > 5:
                        continue
                else:
                    silent_run = 0
                filtered_toks.append(t)
            results.append(filtered_toks)
        return results

    def __call__(
        self,
        text: list[str],
        language: list[str],
        reference_audio: list[bytes],
        reference_text: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        import numpy as np

        if not (len(text) == len(language) == len(reference_audio) == len(reference_text) == len(seed)):
            raise ValueError("Mismatched batch lengths")
        if not text:
            return []
        for lang in language:
            norm = lang.split("-")[0].lower()
            if norm not in _SUPPORTED_LANGUAGES:
                raise ValueError(
                    f"CosyVoice 3 does not support language {lang!r}; expected one of {_SUPPORTED_LANGUAGES}"
                )
        if self._llm is None:
            self._load()
        assert self._frontend is not None

        n = len(text)
        sentences: list[tuple[int, int, dict, int]] = []
        with gpu_inference_guard(self._device):
            for at in range(n):
                spk_info = self._speaker_info(reference_audio[at], reference_text[at] or "")
                chunks = list(
                    self._frontend.text_normalize(text[at], split=True, text_frontend=self.text_frontend)
                )
                for idx, chunk in enumerate(chunks):
                    tok, tok_len = self._frontend._extract_text_token(chunk)
                    item = {**spk_info, "text": tok, "text_len": tok_len}
                    sentences.append((at, idx, item, seed[at] + 1_000_003 * idx))

            if not sentences:
                return [encode_wav_bytes(np.empty(0, dtype=np.float32), self._sample_rate)] * n

            # Sort sentences by prompt+text length to minimize LLM padding waste.
            sentences.sort(
                key=lambda s: (
                    int(s[2]["text"].shape[1])
                    + int(s[2]["prompt_text"].shape[1])
                    + int(s[2]["llm_prompt_speech_token"].shape[1])
                )
            )
            token_lists = self._llm_generate_batched([s[2] for s in sentences], [s[3] for s in sentences])

            # Re-sort by total flow length to minimize CFM + HiFT padding waste.
            flow_order = sorted(
                range(len(sentences)),
                key=lambda i: len(token_lists[i]) + int(sentences[i][2]["flow_prompt_speech_token"].shape[1]),
            )
            wavs = _flow_and_hift_batched(
                self,
                [token_lists[i] for i in flow_order],
                [sentences[i][2] for i in flow_order],
            )

            parts_by_row: dict[tuple[int, int], object] = {}
            for pos, wav in zip(flow_order, wavs, strict=True):
                at, idx, _, _ = sentences[pos]
                parts_by_row[at, idx] = wav

            outputs: list[bytes] = []
            for at in range(n):
                parts = [parts_by_row[k].numpy() for k in sorted(parts_by_row) if k[0] == at]
                samples = np.concatenate(parts) if parts else np.empty(0, dtype=np.float32)
                outputs.append(encode_wav_bytes(samples, self._sample_rate))
        return outputs
