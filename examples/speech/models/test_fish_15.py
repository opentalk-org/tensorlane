import unittest
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import fish_15
from examples.speech.models.fish_15 import batch_fish_15, synthesize_fish_15

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"temperature": 0.6}}


class Model:
    """Takes of two chunks (2 and 3 frames), the 1024-token cap, nothing, then a failure."""

    def __init__(self):
        self.calls = []

    def generate_long(self, **settings):
        self.calls.append(dict(draw=torch.rand(1).item(), **settings))
        if len(self.calls) == 4:
            raise ValueError("Prompt is too long")
        for frames in [(2, 3), (1023,), ()][len(self.calls) - 1]:
            yield SimpleNamespace(action="sample", codes=torch.zeros(8, frames, dtype=torch.int))
        yield SimpleNamespace(action="next", codes=None)


class Codec:
    device = "cpu"
    spec_transform = SimpleNamespace(sample_rate=1000)

    def decode(self, indices, feature_lengths):
        return torch.full((1, 1, int(feature_lengths[0]) * 4), 0.1), None


class Fish15Tests(unittest.TestCase):
    def requests(self, count, reference="/ref.wav"):
        voice = Voice(reference_audio=reference, reference_text="Original.")
        return [SynthesisRequest(f"Text {i}.", "pl", voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_reference_and_failure(self):
        model = Model()
        with (
            patch.object(fish_15, "load_fish_15", return_value=(model.generate_long, Codec())) as load,
            patch.object(fish_15, "_reference_codes", return_value="codes") as encode,
        ):
            first, capped, empty, failed = batch_fish_15(SPEC, self.requests(4))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (1000, np.float32, 20))
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        expected = []
        for seed in (43, 44, 45, 46):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call["draw"] for call in model.calls], expected)
        call = model.calls[0]
        self.assertEqual(encode.call_args.args[1], "/ref.wav")
        self.assertEqual(
            (call["text"], call["prompt_text"], call["prompt_tokens"]), ("Text 0.", ["Original."], ["codes"])
        )
        self.assertEqual((call["temperature"], call["top_p"], call["max_new_tokens"]), (0.6, 0.7, 1024))

    def test_no_reference_and_a_checkpoint(self):
        model = Model()
        spec = {**SPEC, "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.object(fish_15, "load_fish_15", return_value=(model.generate_long, Codec())) as load,
            patch.object(fish_15, "checkpoint_file", return_value="/weights.pth") as fetch,
        ):
            batch_fish_15(spec, self.requests(1, reference=None))
        self.assertEqual(fetch.call_args.args, (spec,))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/weights.pth"))
        self.assertEqual((model.calls[0]["prompt_text"], model.calls[0]["prompt_tokens"]), (None, None))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(fish_15, "batch_fish_15", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_fish_15(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_fish_15.batch, batch_fish_15)


if __name__ == "__main__":
    unittest.main()
