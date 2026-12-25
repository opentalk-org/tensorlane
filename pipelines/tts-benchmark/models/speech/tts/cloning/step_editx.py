"""Step-Audio-EditX: StepFun's 3B audio language model (vLLM) with a CosyVoice flow vocoder,
24 kHz, Chinese, English, Japanese and Korean (no Polish), Apache 2.0. CUDA only.

Clones the voice of a reference recording given with its transcript. Loads strictly from local
``model_dir`` and ``tokenizer_dir`` (``ModelSource.LOCAL``, zero hidden downloads), caches
CPU-offloaded prompts in RefCache and uses vLLM and CosyVoice. The reference
encoder currently limits requests to one utterance.
"""

from __future__ import annotations

import os
import tempfile
import weakref
from pathlib import Path
from typing import Literal

from ....audio.wav import decode_wav_bytes, encode_wav_bytes
from ....common.runtime import GenerationLimitError, RefCache, gpu_inference_guard

WEIGHTS = "model-00001.safetensors"
SAMPLE_RATE = 24000
MEL_HOP_SAMPLES = 480
MAX_MODEL_LEN = 8192
AUDIO_TOKEN_OFFSET = 65536
EOT_TOKEN_ID = 3
SUPPORTED_LANGUAGES = frozenset({"zh", "en", "ja", "ko"})
StepPrecision = Literal["bf16", "fp16"]


def _to_device_tree(obj, device):
    import torch

    if isinstance(obj, torch.Tensor):
        return obj.to(device)
    if isinstance(obj, dict):
        return {k: _to_device_tree(v, device) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_to_device_tree(v, device) for v in obj]
    if isinstance(obj, tuple):
        return tuple(_to_device_tree(v, device) for v in obj)
    return obj


class StepEditX:
    """Single-utterance Step-Audio-EditX op (offline vLLM + batched CosyVoice flow/vocoder)."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: StepPrecision = "bf16",
        tokenizer_dir: Path | None = None,
        temperature: float = 0.7,
        gpu_memory_utilization: float = 0.28,
        max_prompt_cache: int = 64,
    ) -> None:
        if precision not in ("bf16", "fp16"):
            raise ValueError(f"Unsupported StepEditX precision {precision!r}; expected 'bf16' or 'fp16'")
        if float(temperature) < 0.0:
            raise ValueError(f"StepEditX temperature must be non-negative, got {temperature!r}")
        if not (0.0 < float(gpu_memory_utilization) <= 1.0):
            raise ValueError(
                f"StepEditX gpu_memory_utilization must be in (0, 1], got {gpu_memory_utilization!r}"
            )
        if int(max_prompt_cache) <= 0:
            raise ValueError(f"StepEditX max_prompt_cache must be positive, got {max_prompt_cache!r}")

        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision: StepPrecision = precision
        self.tokenizer_dir = Path(tokenizer_dir) if tokenizer_dir is not None else None
        self.temperature = float(temperature)
        self.gpu_memory_utilization = float(gpu_memory_utilization)
        self._model = None
        self._device = None
        self._tmpdir = None
        self._prompts: RefCache = RefCache(max_entries=int(max_prompt_cache))

    def _load(self):
        if self._model is not None:
            return self._model
        import torch
        from model_loader import ModelSource
        from tokenizer import StepAudioTokenizer
        from tts import StepAudioTTS

        if not torch.cuda.is_available():
            raise RuntimeError("Step-Audio-EditX requires CUDA")
        if not self.model_dir.is_dir():
            raise FileNotFoundError(f"Step-Audio-EditX model_dir not found at {self.model_dir}")
        if self.checkpoint is not None and not self.checkpoint.is_file():
            raise FileNotFoundError(f"Step-Audio-EditX checkpoint not found at {self.checkpoint}")

        tok_dir = self.tokenizer_dir or (self.model_dir / "tokenizer")
        if not tok_dir.is_dir():
            raise FileNotFoundError(
                f"Step-Audio-Tokenizer directory not found at {tok_dir}; pass `tokenizer_dir`"
            )

        os.environ["VLLM_ATTENTION_BACKEND"] = "TRITON_ATTN"
        os.environ["VLLM_ENABLE_V1_MULTIPROCESSING"] = "0"

        model_path = self.model_dir
        if self.checkpoint is not None:
            weights_target = self.model_dir / WEIGHTS
            if not weights_target.is_file():
                raise FileNotFoundError(f"Cannot override checkpoint: expected {WEIGHTS} in {self.model_dir}")
            tmpdir = tempfile.TemporaryDirectory()
            weakref.finalize(self, tmpdir.cleanup)
            folder = Path(tmpdir.name)
            for file in self.model_dir.iterdir():
                (folder / file.name).symlink_to(self.checkpoint if file.name == WEIGHTS else file)
            self._tmpdir = tmpdir
            model_path = folder

        vllm_dtype = "bfloat16" if self.precision == "bf16" else "float16"
        tokenizer = StepAudioTokenizer(str(tok_dir), model_source=ModelSource.LOCAL)
        with torch.inference_mode():
            model = StepAudioTTS(
                str(model_path),
                tokenizer,
                model_source=ModelSource.LOCAL,
                gpu_memory_utilization=self.gpu_memory_utilization,
                max_model_len=MAX_MODEL_LEN,
                dtype=vllm_dtype,
                cosyvoice_dtype=vllm_dtype,
                cosyvoice_cuda_graph=False,
            )

        self._device = torch.device("cuda")
        self._model = model
        return model

    def _preprocess_prompt_bytes(self, ref_bytes: bytes):
        """Decode reference audio in memory and cache CPU-offloaded features in ``RefCache``."""
        import torch

        model = self._model
        assert model is not None and self._device is not None

        def _compute(data: bytes):
            samples, sr = decode_wav_bytes(data)
            prompt_wav = torch.from_numpy(samples).unsqueeze(0)
            norm = torch.max(torch.abs(prompt_wav), dim=1, keepdim=True)[0]
            if float(norm.item()) > 0.6:
                prompt_wav = prompt_wav / norm * 0.6
            speech_feat, speech_feat_len = model.cosy_model.frontend.extract_speech_feat(prompt_wav, int(sr))
            speech_embedding = model.cosy_model.frontend.extract_spk_embedding(prompt_wav, int(sr))
            vq0206_codes, vq02_codes_ori, vq06_codes_ori = model.audio_tokenizer.wav2token(
                prompt_wav, int(sr)
            )
            prompt_wav_tokens = model.audio_tokenizer.merge_vq0206_to_token_str(
                vq02_codes_ori, vq06_codes_ori
            )
            return _to_device_tree(
                (
                    vq0206_codes,
                    prompt_wav_tokens,
                    speech_feat,
                    speech_feat_len,
                    speech_embedding,
                ),
                torch.device("cpu"),
            )

        return self._prompts.get_or_compute(ref_bytes, _compute)

    def _token2wav_batch(
        self,
        gen_tokens_list: list[list[int]],
        prompt_codes_list: list[list[int]],
        prompt_feats_list: list,
        embeddings_list: list,
    ) -> list:
        """True length-sorted batched CosyVoice flow-matching + HiFT/BigVGAN vocoding."""
        import torch
        import torch.nn.functional as F
        from stepvocoder.cosyvoice2.bigvgan.bigvgan import BigVGAN
        from stepvocoder.cosyvoice2.hifigan.generator import HiFTGenerator
        from stepvocoder.cosyvoice2.utils.mask import make_pad_mask

        assert self._model is not None
        cosy_impl = self._model.cosy_model.cosy_impl
        flow = cosy_impl.flow
        hift = cosy_impl.hift
        device = cosy_impl.device
        dtype = cosy_impl.dtype
        n_timesteps = int(cosy_impl.n_timesteps)

        bsz = len(gen_tokens_list)
        reshaped_gen = [
            cosy_impl._reshape([t - AUDIO_TOKEN_OFFSET for t in toks]) for toks in gen_tokens_list
        ]
        reshaped_prompt = [
            cosy_impl._reshape([t - AUDIO_TOKEN_OFFSET for t in codes]) for codes in prompt_codes_list
        ]

        aligned_feats = []
        total_tok_lens = []
        prompt_mel_lens = []
        for p_tok, g_tok, p_feat in zip(reshaped_prompt, reshaped_gen, prompt_feats_list, strict=True):
            p_len = int(p_tok.shape[0])
            g_len = int(g_tok.shape[0])
            feat_aligned = F.interpolate(
                p_feat.transpose(1, 2).to(device=device, dtype=torch.float32),
                size=p_len * 2,
                mode="nearest",
            ).transpose(1, 2)
            aligned_feats.append(feat_aligned[0].to(dtype=dtype))
            prompt_mel_lens.append(p_len * 2)
            total_tok_lens.append(p_len + g_len)

        order = sorted(range(bsz), key=lambda i: total_tok_lens[i])
        max_tok = max(total_tok_lens)
        tok_shape_tail = reshaped_prompt[0].shape[1:]
        token_pad = torch.zeros((bsz, max_tok, *tok_shape_tail), device=device, dtype=torch.long)
        token_lens = torch.tensor([total_tok_lens[i] for i in order], device=device, dtype=torch.long)
        emb_batch = torch.cat([embeddings_list[i] for i in order], dim=0).to(device=device, dtype=dtype)

        for pos, orig_i in enumerate(order):
            combined = torch.cat([reshaped_prompt[orig_i], reshaped_gen[orig_i]], dim=0).to(device)
            token_pad[pos, : combined.shape[0]] = combined

        emb_proj = flow.spk_embed_affine_layer(F.normalize(emb_batch, dim=1))
        tok_mask = (~make_pad_mask(token_lens)).unsqueeze(-1).to(emb_proj)
        tok_emb = flow.input_embedding(torch.clamp(token_pad, min=0)) * tok_mask
        h, _ = flow.encoder.forward(tok_emb, token_lens)
        h = flow.encoder_proj(h)

        max_mel = int(h.shape[1])
        conds = torch.zeros_like(h)
        total_mel_lens = token_lens * 2
        for pos, orig_i in enumerate(order):
            p_mel_len = prompt_mel_lens[orig_i]
            conds[pos, :p_mel_len] = aligned_feats[orig_i]

        mel_mask = (~make_pad_mask(total_mel_lens)).to(h).unsqueeze(1)
        mu = h.transpose(1, 2).contiguous()
        cond_t = conds.transpose(1, 2).contiguous()

        # Batched Euler ODE with CFG (explicit t_in broadcast for batch_size > 1).
        decoder = flow.decoder
        x = decoder.rand_noise[:, :, :max_mel].expand(bsz, -1, -1).to(device=device, dtype=mu.dtype).clone()
        t_span = torch.linspace(0, 1, n_timesteps + 1, device=device, dtype=mu.dtype)
        t_span = 1 - torch.cos(t_span * 0.5 * torch.pi)

        mask_in = torch.cat([mel_mask, mel_mask], dim=0)
        mu_in = torch.cat([mu, torch.zeros_like(mu)], dim=0)
        spks_in = torch.cat([emb_proj, torch.zeros_like(emb_proj)], dim=0)
        cond_in = torch.cat([cond_t, torch.zeros_like(cond_t)], dim=0)
        cfg_rate = float(decoder.inference_cfg_rate)

        t = t_span[0]
        dt = t_span[1] - t_span[0]
        for step in range(1, len(t_span)):
            x_in = torch.cat([x, x], dim=0)
            t_in = t.expand(2 * bsz)
            dphi_dt = decoder.estimator.forward(x_in, mask_in, mu_in, t_in, spks_in, cond_in)
            cond_v, uncond_v = torch.split(dphi_dt, [bsz, bsz], dim=0)
            x = x + dt * ((1.0 + cfg_rate) * cond_v - cfg_rate * uncond_v)
            t = t + dt
            if step < len(t_span) - 1:
                dt = t_span[step + 1] - t

        # Bucket equal generated mel lengths before vocoding so padding/reflect never bleeds.
        gen_mel_lens = [
            int(total_mel_lens[pos].item()) - prompt_mel_lens[orig_i] for pos, orig_i in enumerate(order)
        ]
        voc_buckets: dict[int, list[tuple[int, int]]] = {}
        for pos, (orig_i, g_len) in enumerate(zip(order, gen_mel_lens, strict=True)):
            voc_buckets.setdefault(g_len, []).append((pos, orig_i))

        restored: list = [None] * bsz
        for g_len in sorted(voc_buckets, reverse=True):
            items = voc_buckets[g_len]
            gen_mels = torch.stack(
                [
                    x[pos, :, prompt_mel_lens[orig_i] : prompt_mel_lens[orig_i] + g_len]
                    for pos, orig_i in items
                ],
                dim=0,
            )
            if isinstance(hift, BigVGAN):
                mel_padded = F.pad(gen_mels, (3, 3), mode="reflect")
                speech_batch = hift.inference(mel_padded).squeeze(1)
            elif isinstance(hift, HiFTGenerator):
                speech_batch, _ = hift.inference(gen_mels)
            else:
                raise TypeError(f"Unsupported CosyVoice vocoder type {type(hift)}")

            speech_cpu = speech_batch.detach().float().cpu().numpy()
            for b_idx, (_, orig_i) in enumerate(items):
                restored[orig_i] = speech_cpu[b_idx, : g_len * MEL_HOP_SAMPLES]
        return restored

    def __call__(
        self,
        text: list[str],
        language: list[str],
        reference_audio: list[bytes | None],
        reference_text: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        if not text:
            return []
        if len(text) > 1:
            raise NotImplementedError("Step-EditX reference encoding exposes only single-item inference")
        if not (len(text) == len(language) == len(reference_audio) == len(reference_text) == len(seed)):
            raise ValueError("All batched inputs to StepEditX must have the same length")
        for lang in language:
            if lang.lower() not in SUPPORTED_LANGUAGES:
                raise ValueError(
                    f"Step-Audio-EditX does not support language {lang!r}; "
                    f"expected one of {sorted(SUPPORTED_LANGUAGES)}"
                )
        for ref_bytes in reference_audio:
            if ref_bytes is None:
                raise ValueError("Step-Audio-EditX requires `reference_audio`")

        from vllm import SamplingParams

        model = self._load()
        assert self._device is not None

        with gpu_inference_guard(self._device):
            prompt_codes_list: list[list[int]] = []
            prompt_feats_list: list = []
            embeddings_list: list = []
            vllm_prompts: list[dict[str, list[int]]] = []
            sampling_params_list: list = []

            for item_text, ref_bytes, ref_text, item_seed in zip(
                text, reference_audio, reference_text, seed, strict=True
            ):
                assert ref_bytes is not None
                vq0206_codes, prompt_wav_tokens, speech_feat, _, speech_embedding = (
                    self._preprocess_prompt_bytes(ref_bytes)
                )
                token_ids = model._encode_audio_edit_clone_prompt(
                    item_text,
                    ref_text or "",
                    "debug",
                    prompt_wav_tokens,
                )
                max_tokens = MAX_MODEL_LEN - len(token_ids)
                if max_tokens <= 0:
                    raise GenerationLimitError("Step-Audio-EditX prompt exceeded max_model_len")

                prompt_codes_list.append(vq0206_codes)
                prompt_feats_list.append(speech_feat)
                embeddings_list.append(speech_embedding)
                vllm_prompts.append({"prompt_token_ids": token_ids})
                sampling_params_list.append(
                    SamplingParams(
                        temperature=self.temperature,
                        max_tokens=max_tokens,
                        seed=int(item_seed),
                        skip_special_tokens=False,
                    )
                )

            vllm_outputs = model.llm.generate(vllm_prompts, sampling_params_list, use_tqdm=False)
            gen_tokens_list: list[list[int]] = []
            for out in vllm_outputs:
                seq_out = out.outputs[0]
                if seq_out.finish_reason == "length":
                    raise GenerationLimitError("Step-Audio-EditX reached its generation limit")
                tok_ids = list(seq_out.token_ids)
                if tok_ids and tok_ids[-1] == EOT_TOKEN_ID:
                    tok_ids = tok_ids[:-1]
                if not tok_ids:
                    raise ValueError("Step-Audio-EditX generated zero audio tokens")
                gen_tokens_list.append(tok_ids)

            waveforms = self._token2wav_batch(
                gen_tokens_list,
                prompt_codes_list,
                prompt_feats_list,
                embeddings_list,
            )

        return [encode_wav_bytes(wav, SAMPLE_RATE) for wav in waveforms]
