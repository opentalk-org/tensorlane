import unittest
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import supratts
from examples.speech.models.supratts import batch_supratts, synthesize_supratts

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"length_scale": 1.2}}


class Tokenizer:
    def text_to_ids(self, text):
        return list(range(len(text)))


class Model:
    """Mels of 3 frames, of none, then a failure."""

    device = "cpu"

    def __init__(self):
        self.calls = []

    def inference(self, ids, aux_input):
        settings = (self.inference_noise_scale, self.noise_scale_dp, self.length_scale)
        self.calls.append(
            dict(ids=ids, lengths=aux_input["x_lengths"], draw=torch.rand(1).item(), settings=settings)
        )
        if len(self.calls) == 3:
            raise ValueError("no tokens")
        return {"model_outputs": torch.zeros(1, [3, 0][len(self.calls) - 1], 80)}


class Vocoder:
    def inference(self, mel):
        return torch.full((1, 1, mel.shape[2] * 2), 0.1)


class SupraTTSTests(unittest.TestCase):
    def requests(self, count):
        return [SynthesisRequest(f"Text {i}.", "en", Voice(), 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_settings_and_failure(self):
        model = Model()
        loaded = (Tokenizer(), model, Vocoder(), 22050)
        with patch.object(supratts, "load_supratts", return_value=loaded) as load:
            first, empty, failed = batch_supratts(SPEC, self.requests(3))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual(
            (first.sample_rate, first.samples.dtype, first.samples.shape), (22050, np.float32, (6,))
        )
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        expected = []
        for seed in (43, 44, 45):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call["draw"] for call in model.calls], expected)
        call = model.calls[0]
        self.assertEqual((call["ids"].tolist(), call["lengths"].tolist()), ([list(range(7))], [7]))
        self.assertEqual(call["settings"], (0.333, 0.8, 1.2))

    def test_a_checkpoint_reaches_the_loader(self):
        loaded = (Tokenizer(), Model(), Vocoder(), 22050)
        with (
            patch.object(supratts, "load_supratts", return_value=loaded) as load,
            patch.object(supratts, "checkpoint_file", return_value="/weights"),
        ):
            batch_supratts({**SPEC, "checkpoint": {"id": "row"}}, self.requests(1))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/weights"))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(supratts, "batch_supratts", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_supratts(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_supratts.batch, batch_supratts)


if __name__ == "__main__":
    unittest.main()
