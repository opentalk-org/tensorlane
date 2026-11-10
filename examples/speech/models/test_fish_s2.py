import unittest
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import fish_s2
from examples.speech.models.fish_s2 import batch_fish_s2, synthesize_fish_s2

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"temperature": 0.6}}


class Model:
    """Takes of two chunks (2 and 3 frames), the 1024-token cap, nothing, then a failure."""

    sample_rate = 1000

    def __init__(self):
        self.calls = []
        self.encoded = []

    def generate(self, **settings):
        self.calls.append(dict(draw=torch.rand(1).item(), **settings))
        if len(self.calls) == 4:
            raise ValueError("Prompt is too long")
        for frames in [(2, 3), (1024,), ()][len(self.calls) - 1]:
            yield SimpleNamespace(action="sample", codes=torch.zeros(10, frames, dtype=torch.int))
        yield SimpleNamespace(action="next", codes=None)

    def encode(self, path):
        self.encoded.append(path)
        return torch.zeros(10, 7, dtype=torch.int)

    def decode(self, codes):
        return torch.full((codes.shape[1] * 4,), 0.1, dtype=torch.bfloat16)


class FishS2Tests(unittest.TestCase):
    def requests(self, count, reference="/ref.wav"):
        voice = Voice(reference_audio=reference, reference_text="Original.")
        return [SynthesisRequest(f"Text {i}.", "pl", voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_reference_and_failure(self):
        model = Model()
        with patch.object(fish_s2, "load_fish_s2", return_value=model) as load:
            first, capped, empty, failed = batch_fish_s2(SPEC, self.requests(4))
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
        self.assertEqual(model.encoded, ["/ref.wav"])
        self.assertEqual((call["text"], call["prompt_text"]), ("Text 0.", ["Original."]))
        self.assertEqual(call["prompt_tokens"][0].shape, (10, 7))
        self.assertEqual((call["temperature"], call["top_k"], call["max_new_tokens"]), (0.6, 30, 1024))

    def test_no_reference_and_a_checkpoint(self):
        model = Model()
        spec = {**SPEC, "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.object(fish_s2, "load_fish_s2", return_value=model) as load,
            patch.object(fish_s2, "checkpoint_file", return_value="/weights.safetensors") as fetch,
        ):
            batch_fish_s2(spec, self.requests(1, reference=None))
        self.assertEqual(fetch.call_args.args, (spec,))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/weights.safetensors"))
        self.assertEqual((model.calls[0]["prompt_text"], model.calls[0]["prompt_tokens"]), (None, None))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(fish_s2, "batch_fish_s2", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_fish_s2(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_fish_s2.batch, batch_fish_s2)


if __name__ == "__main__":
    unittest.main()
