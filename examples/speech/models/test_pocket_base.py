import unittest
from types import SimpleNamespace
from unittest.mock import patch

import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import pocket_base
from examples.speech.models.pocket_base import batch_pocket_base, synthesize_pocket_base

SPEC = {"device": "cpu", "inference": {"temperature": 0.5}}


class PocketBaseTests(unittest.TestCase):
    def test_each_take_has_its_seed_reference_and_failure(self):
        calls = []

        def generate_audio(prompt, text):
            calls.append((prompt, text, torch.rand(1).item()))
            return torch.full((1, [3, 0][len(calls) - 1]), 0.25)

        model = SimpleNamespace(sample_rate=24000, generate_audio=generate_audio)
        voice = Voice(reference_audio="/ref.wav")
        requests = [
            SynthesisRequest("One.", "en", voice, 43, "test"),
            SynthesisRequest("Two.", "en", voice, 44, "test"),
            SynthesisRequest("Trzy.", "pl", voice, 45, "test"),
            SynthesisRequest("Four.", "en", Voice(), 46, "test"),
        ]
        with (
            patch.object(pocket_base, "load_pocket_base", return_value=model) as load,
            patch.object(pocket_base, "_prompt", side_effect=lambda *key: key) as prompt,
        ):
            first, empty, polish, unreferenced = batch_pocket_base(SPEC, requests)
        self.assertEqual(load.call_args.args, (0.5, "cpu"))
        self.assertEqual((first.sample_rate, first.samples.tolist()), (24000, [0.25] * 3))
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(polish, ValueError)
        self.assertIsInstance(unreferenced, ValueError)
        self.assertEqual(prompt.call_args.args, (0.5, "cpu", "/ref.wav"))
        expected = []
        for seed in (43, 44):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual(
            [(text, draw) for _, text, draw in calls], list(zip(["One.", "Two."], expected, strict=True))
        )

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(
                pocket_base, "batch_pocket_base", return_value=[GenerationLimitError("cap")]
            ) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_pocket_base(SPEC, "request")
        self.assertEqual(batch.call_args.args[1], ["request"])
        self.assertIs(synthesize_pocket_base.batch, batch_pocket_base)


if __name__ == "__main__":
    unittest.main()
