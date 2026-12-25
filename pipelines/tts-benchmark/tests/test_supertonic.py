"""Batch parity against the original Supertonic 3 ONNX sessions."""

import os
import sys
import unittest
from pathlib import Path

from ..models.audio.wav import decode_wav_bytes
from ..models.speech.tts.supertonic import Supertonic, _chunk_text


class SupertonicBatch(unittest.TestCase):
    def test_long_unbroken_words_respect_sequence_budget(self):
        self.assertEqual(_chunk_text("abcdefghijk", 4), ["abcd", "efgh", "ijk"])

    @unittest.skipUnless(
        os.environ.get("SUPERTONIC_WEIGHTS"),
        "set SUPERTONIC_WEIGHTS to a Supertonic 3 directory",
    )
    def test_mixed_language_batch_matches_unpadded_upstream(self):
        import numpy as np
        import onnxruntime
        from supertonic import loader
        from supertonic.core import Supertonic as Core

        class SeededReference(Core):
            """Use the same per-utterance PCG64 stream with upstream's original single-item inference."""

            def sample_noisy_latent(self, duration):
                samples = int((duration * self.sample_rate)[0])
                stride = self.base_chunk_size * self.chunk_compress_factor
                frames = (samples + stride - 1) // stride
                shape = (1, self.ldim * self.chunk_compress_factor, frames)
                noise = np.random.default_rng(self.seed).standard_normal(shape, dtype=np.float32)
                return noise, np.ones((1, 1, frames), dtype=np.float32)

        root = Path(os.environ["SUPERTONIC_WEIGHTS"])
        op = Supertonic(root, intra_op_threads=2)
        texts = [
            "Hello.",
            "Dziękuję!",
            "Your telephone number is five four three.",
            "Proszę wybrać temat.",
        ]
        languages = ["en", "pl", "en", "pl"]
        voices = ["F1", "M1", "M1", "F1"]
        seeds = [17, 43, 12, 30]
        calls = []

        def trace(frame, event, result):
            if event == "call" and frame.f_code is onnxruntime.InferenceSession.run.__code__:
                args = frame.f_locals
                calls.append((args["self"], {len(x) for x in args["input_feed"].values()}))

        old = sys.getprofile()
        try:
            sys.setprofile(trace)
            batch = op(texts, languages, voices, seeds)
        finally:
            sys.setprofile(old)
        core = op._model
        sessions = (
            [core.dp_ort, core.text_enc_ort] + [core.vector_est_ort] * op.total_steps + [core.vocoder_ort]
        )
        self.assertEqual(calls, [(session, {len(texts)}) for session in sessions])

        reference = SeededReference(
            loader.load_configs(root),
            loader.load_text_processor(root),
            *loader.load_onnx_modules(root, intra_op_num_threads=2),
        )
        for audio, text, lang, voice, seed in zip(batch, texts, languages, voices, seeds, strict=True):
            with self.subTest(text=text):
                reference.seed = seed
                style = loader.load_voice_style_from_name(root, voice)
                wave, duration = reference([text], style, op.total_steps, op.speed, lang)
                actual, rate = decode_wav_bytes(audio)
                self.assertEqual(rate, reference.sample_rate)
                expected = wave[0, : int((duration * rate)[0])].clip(-1, 1)
                self.assertEqual(actual.shape, expected.shape)
                self.assertLess(float(np.sqrt(((expected - actual) ** 2).mean())), 0.0001)
