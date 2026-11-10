import types
import unittest
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import parler
from examples.speech.models.parler import DESCRIPTION, batch_parler, synthesize_parler

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"temperature": 0.8, "max_length": 110}}


def tokenizer(text, return_tensors):
    ids = torch.tensor([[len(text)]])
    return types.SimpleNamespace(input_ids=ids, attention_mask=torch.ones_like(ids), text=text)


class Model:
    """Padded takes of 2 samples, of the 101-frame cap and of no valid frame, then a failure."""

    device = "cpu"
    config = types.SimpleNamespace(sampling_rate=44100)
    decoder = types.SimpleNamespace(num_codebooks=9)

    def __init__(self):
        self.calls = []

    def generate(self, **settings):
        self.calls.append(dict(draw=torch.rand(1).item(), **settings))
        if len(self.calls) == 4:
            raise ValueError("Input length exceeds max_length")
        length = [2, 100 * 512, 1][len(self.calls) - 1]
        return types.SimpleNamespace(sequences=torch.full((1, length + 3), 0.1), audios_length=[length])


class ParlerTests(unittest.TestCase):
    def requests(self, count, **parameters):
        voice = Voice(parameters=parameters)
        return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_description_and_failure(self):
        model = Model()
        with patch.object(parler, "load_parler", return_value=(model, tokenizer)) as load:
            first, capped, empty, failed = batch_parler(SPEC, self.requests(4, description="A calm voice."))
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
        self.assertEqual(
            (call["input_ids"].item(), call["prompt_input_ids"].item()), (len("A calm voice."), 7)
        )
        self.assertEqual((call["attention_mask"].item(), call["prompt_attention_mask"].item()), (1, 1))
        self.assertEqual(
            (call["temperature"], call["do_sample"], call["max_length"], call["return_dict_in_generate"]),
            (0.8, True, 110, True),
        )

    def test_the_default_description_from_a_checkpoint(self):
        model = Model()
        spec = {**SPEC, "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.object(parler, "load_parler", return_value=(model, tokenizer)) as load,
            patch.object(parler, "checkpoint_file", return_value="/blob") as fetch,
        ):
            batch_parler(spec, self.requests(1))
        self.assertEqual((fetch.call_args.args, load.call_args.args), ((spec,), ("exact", "pinned", "/blob")))
        self.assertEqual(model.calls[0]["input_ids"].item(), len(DESCRIPTION))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(parler, "batch_parler", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_parler(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_parler.batch, batch_parler)


if __name__ == "__main__":
    unittest.main()
