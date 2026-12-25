"""Build and cache KittenTTS 2 voice prefixes and S3 conditioning."""

from __future__ import annotations

from pathlib import Path

from ....audio.wav import decode_wav_bytes


class _KittenReferences:
    def _speaker_encoder(self):
        if self._speaker_model is None:
            from kittenml.kittentts2.speaker_embedding import (
                load_speaker_embedding_model,
            )

            spk_path = self.model_dir / self._config.get("speaker_embedding", "speaker/model.safetensors")
            if not spk_path.is_file():
                raise FileNotFoundError(f"KittenTTS2 speaker encoder not found at {spk_path}")
            self._speaker_model = load_speaker_embedding_model(spk_path, device=self._device)
        return self._speaker_model

    def _build_reference(
        self,
        embedding,
        ref_tokens: list[int],
        transcript: str,
        conditioning: dict[str, object],
    ) -> dict[str, object]:
        import numpy as np
        import torch
        from kittenml.kittentts2.prompt import build_reference_prefix

        assert self._tokenizer is not None and self._token_map is not None
        transcript_ids = self._tokenizer.encode(transcript.strip(), add_special_tokens=False)
        emb_tensor = torch.tensor(
            np.asarray(embedding, dtype=np.float32),
            device=self._device,
            dtype=self._dtype,
        ).unsqueeze(0)
        return {
            "prefix": build_reference_prefix(self._token_map, transcript_ids, ref_tokens),
            "embedding": emb_tensor,
            "conditioning": conditioning,
        }

    def _voice_reference(self, voice: str) -> dict[str, object]:
        if voice not in self._voices:
            raise ValueError(f"Voice {voice!r} not available. Choose from: {sorted(self._voices)}")
        cached = self._voice_cache.get(voice)
        if cached is not None:
            return cached

        import numpy as np
        from kittenml.kittentts2.s3gen import S3GEN_SR
        from kittenml.kittentts2.vocoder import (
            DECODER_COND_SECONDS,
            DECODER_MIN_SECONDS,
        )

        assert self._s3gen is not None
        spec = self._voices[voice]
        with np.load(spec["artifacts"]) as artifacts:
            embedding = np.asarray(artifacts["embedding"], dtype=np.float32)
            ref_tokens = artifacts["reference_tokens"].tolist()
        wav24, _ = decode_wav_bytes(Path(spec["reference"]), rate=S3GEN_SR)
        needed = int(DECODER_MIN_SECONDS * S3GEN_SR)
        if len(wav24) < needed:
            wav24 = np.tile(wav24, int(np.ceil(needed / len(wav24))))
        wav24 = wav24[: int(DECODER_COND_SECONDS * S3GEN_SR)].astype(np.float32)
        conditioning = self._s3gen.embed_ref(wav24, S3GEN_SR, device=self._device)
        built = self._build_reference(embedding, ref_tokens, spec["transcript"], conditioning)
        self._voice_cache[voice] = built
        return built

    def _clone_reference(self, ref_bytes: bytes, ref_text: str | None) -> dict[str, object]:
        if not ref_text or not ref_text.strip():
            raise ValueError(
                "KittenTTS 2 requires reference_text when reference_audio is provided (offline mode)"
            )
        transcript = ref_text.strip()

        def compute(raw_bytes: bytes) -> dict[str, object]:
            import numpy as np
            import torch
            from kittenml.kittentts2.s3gen import S3_SR, S3GEN_SR
            from kittenml.kittentts2.vocoder import (
                DECODER_COND_SECONDS,
                DECODER_MIN_SECONDS,
            )

            assert self._s3gen is not None
            wav16, _ = decode_wav_bytes(raw_bytes, rate=S3_SR)
            wav16_t = torch.from_numpy(np.ascontiguousarray(wav16)).float().to(self._device)
            raw_emb = self._speaker_encoder()(wav16_t.view(1, 1, -1)).squeeze(0).float().cpu().numpy()
            norm = float(np.linalg.norm(raw_emb))
            embedding = (raw_emb / norm).astype(np.float32) if norm > 0 else raw_emb

            tok_out, tok_lens = self._s3gen.tokenizer(wav16_t.unsqueeze(0))
            ref_tokens = tok_out[0, : int(tok_lens[0].item())].long().cpu().tolist()

            wav24, _ = decode_wav_bytes(raw_bytes, rate=S3GEN_SR)
            needed = int(DECODER_MIN_SECONDS * S3GEN_SR)
            if len(wav24) < needed:
                wav24 = np.tile(wav24, int(np.ceil(needed / len(wav24))))
            wav24 = wav24[: int(DECODER_COND_SECONDS * S3GEN_SR)].astype(np.float32)
            conditioning = self._s3gen.embed_ref(wav24, S3GEN_SR, device=self._device)
            return self._build_reference(embedding, ref_tokens, transcript, conditioning)

        return self._ref_cache.get_or_compute(ref_bytes, compute, salt=transcript)
