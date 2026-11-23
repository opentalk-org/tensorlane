import unittest
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import melotts
from examples.speech.models.melotts import batch_melotts, synthesize_melotts

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"speed": 1.2}}


class Model:
    """Takes of 2 samples, nothing, then a failure."""

    hps = SimpleNamespace(data=SimpleNamespace(sampling_rate=1000, spk2id={"EN-US": 0, "EN-BR": 3}))

    def __init__(self):
        self.calls = []

    def tts_to_file(self, text, speaker_id, **settings):
        self.calls.append(dict(text=text, speaker=speaker_id, draw=torch.rand(1).item(), **settings))
        if len(self.calls) == 3:
            raise ValueError("no phones")
        return np.full([2, 0][len(self.calls) - 1], 0.1, dtype=np.float64)


class MeloTTSTests(unittest.TestCase):
    def requests(self, count, **parameters):
        voice = Voice(parameters=parameters)
        return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_voice_and_failure(self):
        model = Model()
        with patch.object(melotts, "load_melotts", return_value=model) as load:
            first, empty, failed = batch_melotts(SPEC, self.requests(3, voice="EN-BR"))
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
        self.assertEqual((call["text"], call["speaker"], call["output_path"]), ("Text 0.", 3, None))
        self.assertEqual((call["speed"], call["noise_scale"], call["quiet"]), (1.2, 0.6, True))

    def test_the_default_voice_and_a_checkpoint_reaches_the_loader(self):
        model = Model()
        spec = {**SPEC, "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.object(melotts, "load_melotts", return_value=model) as load,
            patch.object(melotts, "checkpoint_file", return_value="/G_1000.pth"),
        ):
            batch_melotts(spec, self.requests(1))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/G_1000.pth"))
        self.assertEqual(model.calls[0]["speaker"], 0)

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(melotts, "batch_melotts", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_melotts(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_melotts.batch, batch_melotts)


if __name__ == "__main__":
    unittest.main()
