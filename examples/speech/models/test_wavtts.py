import unittest
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import wavtts
from examples.speech.models.wavtts import batch_wavtts, synthesize_wavtts

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"nfe_step": 16}}


class Infer:
    """Takes of 2 samples, nothing, then a failure."""

    def __init__(self):
        self.references, self.calls = [], []

    def preprocess_ref_audio_text(self, audio, text, show_info=print):
        self.references.append((audio, text))
        return "/clipped.wav", text + " "

    def infer_process(self, reference, transcript, text, model, **settings):
        self.calls.append(
            dict(inputs=(reference, transcript, text, model), draw=torch.rand(1).item(), **settings)
        )
        if len(self.calls) == 3:
            raise KeyError("unknown character")
        return [np.zeros(2, dtype=np.float64), None][len(self.calls) - 1], 16000, None


class WavTTSTests(unittest.TestCase):
    def requests(self, count):
        voice = Voice(reference_audio="/ref.wav", reference_text="Original.")
        return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_reference_and_failure(self):
        infer = Infer()
        with patch.object(wavtts, "load_wavtts", return_value=(infer, "model", "cpu")) as load:
            first, empty, failed = batch_wavtts(SPEC, self.requests(3))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (16000, np.float32, 2))
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, KeyError)
        expected = []
        for seed in (43, 44, 45):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call["draw"] for call in infer.calls], expected)
        self.assertEqual(infer.references[0], ("/ref.wav", "Original."))
        call = infer.calls[0]
        self.assertEqual(call["inputs"], ("/clipped.wav", "Original. ", "Text 0.", "model"))
        self.assertEqual((call["nfe_step"], call["cfg_strength"], call["speed"]), (16, 3.0, 1.0))
        self.assertEqual((call["device"], call["progress"]), ("cpu", None))

    def test_a_checkpoint_reaches_the_loader(self):
        spec = {**SPEC, "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.object(wavtts, "checkpoint_file", return_value="/blob.pt") as fetch,
            patch.object(wavtts, "load_wavtts", return_value=(Infer(), "model", "cpu")) as load,
        ):
            batch_wavtts(spec, self.requests(1))
        self.assertEqual(fetch.call_args.args, (spec,))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/blob.pt"))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(wavtts, "batch_wavtts", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_wavtts(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_wavtts.batch, batch_wavtts)


if __name__ == "__main__":
    unittest.main()
