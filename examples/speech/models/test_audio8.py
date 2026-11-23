import unittest
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import audio8
from examples.speech.models.audio8 import batch_audio8, synthesize_audio8

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"max_tokens": 4}}


class Core:
    """Codes of 2, 4 (the cap) and 0 frames for three rows; -1 pads a finished row."""

    def generate_codes(self, prefixes, suffixes, codes, lengths, **settings):
        self.call = dict(prefixes=prefixes, suffixes=suffixes, codes=codes, lengths=lengths, **settings)
        frames = np.full((len(prefixes), 2, 4), -1)
        for row, count in enumerate([2, 4, 0][: len(prefixes)]):
            frames[row, :, :count] = row + 1
        return frames


class Model:
    sample_rate = 44100

    def __init__(self):
        self.model = Core()
        self.codec = SimpleNamespace(decode=lambda codes: np.full((1, codes.shape[-1] * 3), 0.1))

    def _prompt_segments(self, text, reference_text, referenced):
        return ("prefix:" + reference_text, "suffix:" + text)


class Audio8Tests(unittest.TestCase):
    def requests(self, count):
        voice = Voice(reference_audio="/ref.wav", reference_text="Original.")
        return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]

    def run_batch(self, count):
        model, seeds = Model(), []
        with (
            patch.object(audio8, "load_audio8", return_value=model),
            patch.object(audio8, "_reference_codes", return_value=(np.zeros((2, 5)), np.array([5]))),
            patch.object(audio8, "_sampler", side_effect=lambda values: seeds.append(values) or "sampler"),
        ):
            return model, seeds, batch_audio8(SPEC, self.requests(count))

    def test_batch_cuts_each_take_and_records_its_failure(self):
        model, seeds, (first, capped, empty) = self.run_batch(3)
        self.assertEqual((first.sample_rate, len(first.samples)), (44100, 6))
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIsInstance(empty, RuntimeError)
        self.assertEqual(seeds, [[43, 44, 45]])
        call = model.model.call
        self.assertEqual(call["prefixes"], ["prefix:Original."] * 3)
        self.assertEqual(call["suffixes"], ["suffix:Text 0.", "suffix:Text 1.", "suffix:Text 2."])
        self.assertEqual((len(call["codes"]), call["lengths"].tolist()), (3, [5, 5, 5]))
        self.assertEqual((call["temperature"], call["max_new_tokens"]), (0.7, 4))
        self.assertFalse(hasattr(model.model, "_sample"))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(audio8, "batch_audio8", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_audio8(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_audio8.batch, batch_audio8)


if __name__ == "__main__":
    unittest.main()
