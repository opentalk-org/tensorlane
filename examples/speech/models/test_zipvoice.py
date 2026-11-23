import unittest
from unittest.mock import patch

import numpy as np
import soundfile
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import zipvoice
from examples.speech.models.zipvoice import batch_zipvoice, synthesize_zipvoice

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"num_step": 8}}


class Generate:
    """Files of 2 samples and of none, then a failure."""

    def __init__(self):
        self.calls = []

    def __call__(self, save_path, **settings):
        self.calls.append(dict(draw=torch.rand(1).item(), gradients=torch.is_grad_enabled(), **settings))
        if len(self.calls) == 3:
            raise ValueError("unknown token")
        soundfile.write(
            save_path, np.full([2, 0][len(self.calls) - 1], 0.25, dtype=np.float32), 24000, subtype="FLOAT"
        )


class ZipVoiceTests(unittest.TestCase):
    def requests(self, count):
        voice = Voice(reference_audio="/ref.wav", reference_text="Original.")
        return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_reference_and_failure(self):
        generate = Generate()
        with patch.object(zipvoice, "load_zipvoice", return_value=generate) as load:
            first, empty, failed = batch_zipvoice(SPEC, self.requests(3))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual(
            (first.sample_rate, first.samples.dtype, first.samples.tolist()),
            (24000, np.float32, [0.25, 0.25]),
        )
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        expected = []
        for seed in (43, 44, 45):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call["draw"] for call in generate.calls], expected)
        self.assertFalse(any(call["gradients"] for call in generate.calls))
        call = generate.calls[0]
        self.assertEqual(
            (call["prompt_wav"], call["prompt_text"], call["text"]), ("/ref.wav", "Original.", "Text 0.")
        )
        self.assertEqual((call["num_step"], call["guidance_scale"], call["speed"]), (8, 1.0, 1.0))

    def test_a_checkpoint_reaches_the_loader(self):
        spec = {**SPEC, "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.object(zipvoice, "checkpoint_file", return_value="/blob.safetensors") as fetch,
            patch.object(zipvoice, "load_zipvoice", return_value=Generate()) as load,
        ):
            batch_zipvoice(spec, self.requests(1))
        self.assertEqual(fetch.call_args.args, (spec,))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/blob.safetensors"))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(zipvoice, "batch_zipvoice", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_zipvoice(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_zipvoice.batch, batch_zipvoice)


if __name__ == "__main__":
    unittest.main()
