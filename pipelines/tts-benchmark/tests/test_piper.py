"""Check actual VITS batch widths, row isolation, and original Piper waveform lengths."""

import os
import sys
import unittest
from pathlib import Path

import numpy as np

from ..models.audio.wav import decode_wav_bytes
from ..models.speech.tts.piper import DEFAULT_VOICES, Piper
from ..models.speech.tts.piper_graph import _noise


class PiperTest(unittest.TestCase):
    def test_padding_and_chunk_seeds(self):
        a = _noise([(3, 0), (3, 1), (12, 0)], 1, [7, 7, 20], 20, 6)
        np.testing.assert_array_equal(a[0, :, :7], _noise([(3, 0)], 1, [7], 7, 6)[0])
        self.assertFalse(a[0, :, 7:].any())
        self.assertFalse(np.array_equal(a[0], a[1]))

    def test_voice_code(self):
        with self.assertRaises(ValueError):
            Piper(Path("."))._resolve_voice_paths("../other")

    def batch(self, op, texts, language, stochastic):
        import onnxruntime as ort

        columns = [
            texts,
            [language] * len(texts),
            [None] * len(texts),
            [12, 31, 423, 65],
        ]
        calls = []

        def trace(frame, event, result):
            if event == "call" and frame.f_code is ort.InferenceSession.run.__code__:
                feeds = frame.f_locals["input_feed"]
                calls.append({len(x) for name, x in feeds.items() if name != "scales" and x.ndim > 0})

        old = sys.getprofile()
        try:
            sys.setprofile(trace)
            actual = op(*columns)
        finally:
            sys.setprofile(old)
        self.assertEqual(calls, [{len(texts)}] * (2 if stochastic else 1))
        return actual, columns

    @unittest.skipUnless(
        os.environ.get("PIPER_WEIGHTS"),
        "set PIPER_WEIGHTS to the Lessac and Gosia models",
    )
    def test_mixed_length_matches_unmodified_export(self):
        import onnxruntime as ort

        op = Piper(Path(os.environ["PIPER_WEIGHTS"]), intra_op_threads=2)
        for lang, texts in [
            (
                "en",
                [
                    "Hello.",
                    "Please wait a moment.",
                    "Thanks!",
                    "Your telephone number is five four three.",
                ],
            ),
            (
                "pl",
                [
                    "Proszę czekać.",
                    "Dziękuję!",
                    "Czy mogę pomóc?",
                    "Proszę wybrać temat.",
                ],
            ),
        ]:
            clips, _ = self.batch(op, texts, lang, False)
            code = DEFAULT_VOICES[lang]
            options = ort.SessionOptions()
            options.intra_op_num_threads = 2
            original = ort.InferenceSession(str(op._resolve_voice_paths(code)[0]), sess_options=options)
            voice = op._get_voice(code)
            for clip, text in zip(clips, texts, strict=True):
                ids = voice.phonemes_to_ids(voice.phonemize(text)[0])
                expected = original.run(
                    ["output"],
                    {
                        "input": np.array([ids], np.int64),
                        "input_lengths": np.array([len(ids)], np.int64),
                        "scales": np.array([0.0, voice.config.length_scale, 0.0], np.float32),
                    },
                )[0].ravel()
                actual, rate = decode_wav_bytes(clip)
                self.assertEqual(rate, voice.config.sample_rate)
                self.assertEqual(actual.shape, expected.shape)
                self.assertLess(float(np.sqrt(((actual - expected) ** 2).mean())), 1e-4)

    @unittest.skipUnless(
        os.environ.get("PIPER_WEIGHTS"),
        "set PIPER_WEIGHTS to the Lessac and Gosia models",
    )
    def test_seeded_duration_and_audio(self):
        op = Piper(
            Path(os.environ["PIPER_WEIGHTS"]),
            intra_op_threads=2,
            noise_scale=None,
            noise_w_scale=None,
        )
        texts = [
            "Hello.",
            "Please wait a moment.",
            "Thanks!",
            "Your telephone number is five four three.",
        ]
        clips, columns = self.batch(op, texts, "en", True)
        for i, clip in enumerate(clips):
            expected = decode_wav_bytes(op(*([col[i]] for col in columns))[0])[0]
            actual = decode_wav_bytes(clip)[0]
            self.assertEqual(actual.shape, expected.shape)
            self.assertLess(float(np.sqrt(((actual - expected) ** 2).mean())), 1e-4)
        self.assertNotEqual(clips[0], op([texts[0]], ["en"], [None], [321])[0])
