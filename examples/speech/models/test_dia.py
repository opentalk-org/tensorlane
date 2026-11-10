import unittest
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import dia
from examples.speech.models.dia import batch_dia, synthesize_dia

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"max_tokens": 13, "temperature": 1.3}}
VOICE = Voice(reference_audio="/ref.wav", reference_text="Original.")


class Model:
    """A 4-frame prompt, so 6 of the 13 tokens are left: takes of 2 samples, the 6-frame
    cap, nothing, then a failure."""

    config = SimpleNamespace(delay_pattern=[0, 2])

    def __init__(self):
        self.calls, self.loaded = [], []

    def load_audio(self, path):
        self.loaded.append(path)
        return torch.zeros(4, 2)

    def generate(self, text, audio_prompt, **settings):
        self.calls.append(dict(text=text, prompt=audio_prompt, draw=torch.rand(1).item(), **settings))
        if len(self.calls) == 4:
            raise ValueError("bad prompt")
        return [np.full(2, 0.1, np.float32), np.full(6 * 512, 0.1, np.float32), None][len(self.calls) - 1]


class DiaTests(unittest.TestCase):
    def requests(self, count, voice=VOICE):
        return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]

    def run_batch(self, model, requests):
        with patch.object(dia, "load_dia", return_value=model) as load:
            return batch_dia(SPEC, requests), load

    def test_each_take_has_its_seed_reference_and_failure(self):
        model = Model()
        (first, capped, empty, failed), load = self.run_batch(model, self.requests(4))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (44100, np.float32, 2))
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        expected = []
        for seed in (43, 44, 45, 46):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call["draw"] for call in model.calls], expected)
        call = model.calls[0]
        self.assertEqual((call["text"], call["prompt"].shape), ("[S1] Original. Text 0.", (4, 2)))
        self.assertEqual(model.loaded, ["/ref.wav"] * 4)
        self.assertEqual((call["max_tokens"], call["temperature"], call["cfg_scale"]), (13, 1.3, 4.0))

    def test_a_take_without_a_reference_has_the_whole_budget(self):
        model = Model()
        (first, kept), _ = self.run_batch(model, self.requests(2, Voice()))
        self.assertEqual((len(first.samples), len(kept.samples)), (2, 6 * 512))
        self.assertEqual((model.calls[0]["text"], model.calls[0]["prompt"]), ("[S1] Text 0.", None))

    def test_a_checkpoint_reaches_the_loader(self):
        with (
            patch.object(dia, "load_dia", return_value=Model()) as load,
            patch.object(dia, "checkpoint_file", return_value="/weights") as fetch,
        ):
            batch_dia(SPEC, [])
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/weights"))
        fetch.assert_called_once_with(SPEC)

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(dia, "batch_dia", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_dia(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_dia.batch, batch_dia)


if __name__ == "__main__":
    unittest.main()
