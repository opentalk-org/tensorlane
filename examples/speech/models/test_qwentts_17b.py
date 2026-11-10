import unittest
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import qwentts_17b
from examples.speech.models.qwentts_17b import batch_qwentts_17b, load_qwentts_17b, synthesize_qwentts_17b

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"non_streaming_mode": True}}


class Model:
    """A take of 3 samples, then one at the 2048-token cap."""

    def __init__(self):
        self.calls = []

    def generate_voice_clone(self, text, **settings):
        self.calls.append(dict(text=text, draw=torch.rand(1).item(), **settings))
        return [np.full([3, 2047 * 1920][len(self.calls) - 1], 0.1, dtype=np.float32)], 24000


class Qwen17bTests(unittest.TestCase):
    def requests(self, count):
        voice = Voice(reference_audio="/ref.wav", reference_text="Original.")
        return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]

    def test_each_take_clones_the_reference_from_its_seed(self):
        model = Model()
        with patch.object(qwentts_17b, "load_qwentts_17b", return_value=model) as load:
            first, capped = batch_qwentts_17b(SPEC, self.requests(2))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, len(first.samples)), (24000, 3))
        self.assertIsInstance(capped, GenerationLimitError)
        expected = []
        for seed in (43, 44):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call["draw"] for call in model.calls], expected)
        call = model.calls[0]
        self.assertEqual(
            (call["text"], call["language"], call["ref_audio"], call["ref_text"]),
            ("Text 0.", "English", "/ref.wav", "Original."),
        )
        self.assertEqual((call["non_streaming_mode"], call["temperature"]), (True, 0.9))

    def test_a_voice_without_a_reference_is_left_to_the_model(self):
        model = Model()
        with patch.object(qwentts_17b, "load_qwentts_17b", return_value=model):
            batch_qwentts_17b(SPEC, [SynthesisRequest("Text.", "en", Voice(), 1, "test")])
        self.assertEqual((model.calls[0]["ref_audio"], model.calls[0]["ref_text"]), (None, None))

    def test_the_loader_is_that_of_the_customvoice_model(self):
        with patch.object(qwentts_17b, "load_qwentts_06b", return_value="model") as load:
            self.assertEqual(load_qwentts_17b("exact", "pinned", "/step.safetensors"), "model")
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/step.safetensors"))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(
                qwentts_17b, "batch_qwentts_17b", return_value=[GenerationLimitError("cap")]
            ) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_qwentts_17b(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_qwentts_17b.batch, batch_qwentts_17b)


if __name__ == "__main__":
    unittest.main()
