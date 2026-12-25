"""Probe the neural input widths and row isolation of the two released Inflect v2 voices."""

import os
import sys
import unittest
from pathlib import Path

import numpy as np

from ..models.audio.wav import decode_wav_bytes
from ..models.speech.tts.inflect import Inflect


@unittest.skipUnless(
    os.environ.get("INFLECT_WEIGHTS"),
    "set INFLECT_WEIGHTS to the Micro and Nano parent",
)
class ReleasedInflect(unittest.TestCase):
    def test_padding_seed_and_output_order(self):
        texts = [
            "Thanks!",
            "Please wait a moment.",
            "Your phone number is five four three.",
        ]
        columns = [texts, ["en"] * 3, [None] * 3, [17, 43, 123]]
        stages = {
            "encode": "tokens",
            "durations": "x",
            "reverse_flow": "x",
            "decode": "x",
        }
        # Sample counts from the original releases with the same texts and seeds.
        for voice, lengths in [
            ("Micro", [16896, 32768, 50432]),
            ("Nano", [17664, 32768, 51712]),
        ]:
            with self.subTest(voice=voice):
                op = Inflect(Path(os.environ["INFLECT_WEIGHTS"]) / voice)
                op._load()
                calls = []

                def trace(frame, event, result, op=op, calls=calls):
                    name = frame.f_code.co_name
                    if event == "call" and name in stages and frame.f_locals.get("self") is op._model:
                        calls.append((name, len(frame.f_locals[stages[name]])))

                old = sys.getprofile()
                try:
                    sys.setprofile(trace)
                    audio = op(*columns)
                finally:
                    sys.setprofile(old)
                self.assertEqual(calls, [(name, 3) for name in stages])
                reverse = op(*(c[::-1] for c in columns))
                for i, clip in enumerate(audio):
                    samples, rate = decode_wav_bytes(clip)
                    self.assertEqual((rate, len(samples)), (24000, lengths[i]))
                    single = op(*([c[i]] for c in columns))[0]
                    for other in (reverse[-1 - i], single):
                        expected, _ = decode_wav_bytes(other)
                        self.assertEqual(expected.shape, samples.shape)
                        self.assertLess(float(np.sqrt(((samples - expected) ** 2).mean())), 0.0001)
