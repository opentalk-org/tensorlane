import unittest
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import soprano
from examples.speech.models.soprano import batch_soprano, keep_sentences, synthesize_soprano

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"temperature": 0.3}}


class Model:
    """Takes of 2 samples, one with a sentence cut at the token cap, nothing, then a failure."""

    def __init__(self):
        self.calls = []

    def infer(self, text, **settings):
        self.calls.append(dict(text=text, draw=torch.rand(1).item(), **settings))
        if len(self.calls) == 4:
            raise ValueError("no sentence")
        self.sentences = [
            {"finish_reason": "stop"},
            {"finish_reason": ["stop", "length", "stop"][len(self.calls) - 1]},
        ]
        return torch.full(([2, 2, 0][len(self.calls) - 1],), 0.1)


class SopranoTests(unittest.TestCase):
    def requests(self, count):
        return [SynthesisRequest(f"Text {i}.", "en", Voice(), 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_settings_and_failure(self):
        model = Model()
        with patch.object(soprano, "load_soprano", return_value=model) as load:
            first, capped, empty, failed = batch_soprano(SPEC, self.requests(4))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (32000, np.float32, 2))
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        expected = []
        for seed in (43, 44, 45, 46):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call["draw"] for call in model.calls], expected)
        call = model.calls[0]
        self.assertEqual(
            (call["text"], call["temperature"], call["top_p"], call["repetition_penalty"]),
            ("Text 0.", 0.3, 0.95, 1.2),
        )

    def test_the_backend_answers_of_the_last_call_are_kept(self):
        answers = [{"finish_reason": "length", "hidden_state": None}]
        calls = []

        def infer(prompts, **sampling):
            calls.append((prompts, sampling))
            return answers

        model = keep_sentences(SimpleNamespace(pipeline=SimpleNamespace(infer=infer)))
        self.assertIs(model.pipeline.infer(["[STOP][TEXT]a[START]"], top_p=0.9), answers)
        self.assertIs(model.sentences, answers)
        self.assertEqual(calls, [(["[STOP][TEXT]a[START]"], {"top_p": 0.9})])

    def test_a_checkpoint_reaches_the_loader(self):
        with (
            patch.object(soprano, "load_soprano", return_value=Model()) as load,
            patch.object(soprano, "checkpoint_file", return_value="/weights"),
        ):
            batch_soprano({**SPEC, "checkpoint": {"id": "row"}}, self.requests(1))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/weights"))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(soprano, "batch_soprano", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_soprano(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_soprano.batch, batch_soprano)


if __name__ == "__main__":
    unittest.main()
