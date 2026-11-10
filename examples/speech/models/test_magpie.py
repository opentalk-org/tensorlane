import unittest
from dataclasses import dataclass
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import magpie
from examples.speech.models.magpie import batch_magpie, synthesize_magpie

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"temperature": 0.6}}


@dataclass
class Parameters:
    temperature: float = 0.7
    topk: int = 80


class Model:
    """Takes of 2 samples in a padded row, nothing, then a failure."""

    output_sample_rate = 1000

    def __init__(self):
        self.calls = []

    def do_tts(self, transcript, **settings):
        parameters = self.inference_parameters
        self.calls.append(dict(text=transcript, draw=torch.rand(1).item(), parameters=parameters, **settings))
        if len(self.calls) == 3:
            raise ValueError("speaker_indices values must be in range")
        return torch.full((1, 5), 0.1), torch.tensor([[2, 0][len(self.calls) - 1]])


class MagpieTests(unittest.TestCase):
    def requests(self, count, **parameters):
        voice = Voice(parameters=parameters)
        return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_voice_cut_and_failure(self):
        model, published = Model(), Parameters()
        with patch.object(magpie, "load_magpie", return_value=(model, published)) as load:
            first, empty, failed = batch_magpie(SPEC, self.requests(3, speaker_index=4))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (1000, np.float32, 2))
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        expected = []
        for seed in (43, 44, 45):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call["draw"] for call in model.calls], expected)
        call = model.calls[0]
        self.assertEqual((call["text"], call["language"], call["speaker_index"]), ("Text 0.", "en", 4))
        self.assertEqual((call["apply_TN"], call["parameters"]), (False, Parameters(temperature=0.6)))
        self.assertEqual(published, Parameters())

    def test_the_default_voice_and_a_checkpoint_reaches_the_loader(self):
        model = Model()
        spec = {"model_id": "exact", "revision": "pinned", "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.object(magpie, "load_magpie", return_value=(model, Parameters())) as load,
            patch.object(magpie, "checkpoint_file", return_value="/step.nemo"),
        ):
            batch_magpie(spec, self.requests(1))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/step.nemo"))
        self.assertEqual((model.calls[0]["speaker_index"], model.calls[0]["parameters"]), (0, Parameters()))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(magpie, "batch_magpie", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_magpie(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_magpie.batch, batch_magpie)


if __name__ == "__main__":
    unittest.main()
