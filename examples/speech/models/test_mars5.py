import logging
import unittest
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import mars5
from examples.speech.models.mars5 import batch_mars5, synthesize_mars5

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"temperature": 0.6}}


class Model:
    """Takes of 2 samples, nothing, a failure, one that used its whole budget, and 2 samples."""

    sr = 1000

    def __init__(self):
        self.calls = []

    def tts(self, text, ref_audio, ref_transcript, cfg):
        self.calls.append((text, ref_audio, ref_transcript, cfg, torch.rand(1).item()))
        if len(self.calls) == 3:
            raise AssertionError("Only beam width of 1 is supported")
        if len(self.calls) == 4:
            logging.warning("[autoregressive generation] output length = 2000 -- inference likely failed")
        return torch.zeros(3), torch.full(([2, 0, 2, 2, 2][len(self.calls) - 1],), 0.1)


class Mars5Tests(unittest.TestCase):
    def requests(self, count, transcript="Original."):
        voice = Voice(reference_audio="/ref.wav", reference_text=transcript)
        return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_reference_and_failure(self):
        model = Model()
        with (
            patch.object(mars5, "load_mars5", return_value=(model, dict)) as load,
            patch.object(mars5, "_reference", return_value="samples") as reference,
        ):
            first, empty, failed, capped, after = batch_mars5(SPEC, self.requests(5))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual(reference.call_args.args, ("/ref.wav", 1000))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (1000, np.float32, 2))
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, AssertionError)
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertEqual(len(after.samples), 2)
        expected = []
        for seed in (43, 44, 45, 46, 47):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call[4] for call in model.calls], expected)
        text, ref_audio, transcript, cfg, _ = model.calls[0]
        self.assertEqual((text, ref_audio, transcript), ("Text 0.", "samples", "Original."))
        self.assertEqual((cfg["deep_clone"], cfg["temperature"], cfg["top_k"]), (True, 0.6, 200))

    def test_a_reference_without_transcript_is_a_shallow_clone_and_a_checkpoint_reaches_the_loader(self):
        model = Model()
        spec = {**SPEC, "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.object(mars5, "load_mars5", return_value=(model, dict)) as load,
            patch.object(mars5, "_reference", return_value="samples"),
            patch.object(mars5, "checkpoint_file", return_value="/ar.safetensors") as checkpoint,
        ):
            batch_mars5(spec, self.requests(1, transcript=None))
        self.assertEqual(checkpoint.call_args.args, (spec,))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/ar.safetensors"))
        self.assertEqual((model.calls[0][2], model.calls[0][3]["deep_clone"]), (None, False))

    def test_a_failure_of_the_device_fails_the_batch(self):
        class Full:
            sr = 1000

            def tts(self, *args, **settings):
                raise RuntimeError("CUDA out of memory. Tried to allocate 454.00 MiB.")

        with (
            patch.object(mars5, "load_mars5", return_value=(Full(), dict)),
            patch.object(mars5, "_reference", return_value="samples"),
            self.assertRaisesRegex(RuntimeError, "CUDA out of memory"),
        ):
            batch_mars5(SPEC, self.requests(2))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(mars5, "batch_mars5", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_mars5(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_mars5.batch, batch_mars5)


if __name__ == "__main__":
    unittest.main()
