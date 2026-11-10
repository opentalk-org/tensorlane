import os
import tempfile
import unittest
from unittest.mock import patch

import numpy as np
import soundfile
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import metavoice
from examples.speech.models.metavoice import batch_metavoice, synthesize_metavoice

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"top_p": 0.9}}


class Model:
    """Files of 2 samples and of none, then a failure."""

    def __init__(self, directory):
        self.directory, self.calls = directory, []

    def synthesise(self, text, spk_ref_path, **settings):
        self.calls.append(dict(text=text, reference=spk_ref_path, draw=torch.rand(1).item(), **settings))
        if len(self.calls) == 3:
            raise ValueError("Audio file is too short")
        path = os.path.join(self.directory, f"{len(self.calls)}.wav")
        soundfile.write(path, np.full([2, 0][len(self.calls) - 1], 0.5, dtype=np.float32), 48000)
        return path


class MetaVoiceTests(unittest.TestCase):
    def requests(self, count):
        voice = Voice(reference_audio="/ref.wav", reference_text="Original.")
        return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_reference_and_failure(self):
        with tempfile.TemporaryDirectory() as directory:
            model = Model(directory)
            with patch.object(metavoice, "load_metavoice", return_value=model) as load:
                first, empty, failed = batch_metavoice(SPEC, self.requests(3))
            self.assertEqual(os.listdir(directory), [])
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (48000, np.float32, 2))
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        expected = []
        for seed in (43, 44, 45):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call["draw"] for call in model.calls], expected)
        call = model.calls[0]
        self.assertEqual((call["text"], call["reference"]), ("Text 0.", "/ref.wav"))
        self.assertEqual((call["top_p"], call["guidance_scale"], call["temperature"]), (0.9, 3.0, 1.0))

    def test_a_checkpoint_reaches_the_loader(self):
        spec = {**SPEC, "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.object(metavoice, "load_metavoice") as load,
            patch.object(metavoice, "checkpoint_file", return_value="/first_stage.pt"),
        ):
            batch_metavoice(spec, [])
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/first_stage.pt"))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(metavoice, "batch_metavoice", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_metavoice(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_metavoice.batch, batch_metavoice)


if __name__ == "__main__":
    unittest.main()
