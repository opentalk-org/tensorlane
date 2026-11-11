import sys
import types
import unittest
from dataclasses import dataclass
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import omnivoice
from examples.speech.models.omnivoice import batch_omnivoice, synthesize_omnivoice

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"num_step": 16}}


@dataclass
class Config:
    num_step: int
    guidance_scale: float
    t_shift: float
    position_temperature: float
    class_temperature: float


PACKAGE = {"omnivoice": types.SimpleNamespace(OmniVoiceGenerationConfig=Config)}


class Model:
    """Takes of 2 samples and of nothing, then a failure."""

    sampling_rate = 24000

    def __init__(self):
        self.calls = []
        self.encoded = []

    def create_voice_clone_prompt(self, ref_audio, ref_text):
        self.encoded.append((ref_audio, ref_text))
        return ("prompt", ref_audio, ref_text)

    def generate(self, **settings):
        self.calls.append(dict(draw=torch.rand(1).item(), **settings))
        if len(self.calls) == 3:
            raise ValueError("ref_audio could not be read")
        return [np.full([2, 0][len(self.calls) - 1], 0.1)]


class OmniVoiceTests(unittest.TestCase):
    def requests(self, count, reference="/ref.wav"):
        voice = Voice(reference_audio=reference, reference_text="Original.")
        return [SynthesisRequest(f"Text {i}.", "pl", voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_reference_and_failure(self):
        model = Model()
        with (
            patch.dict(sys.modules, PACKAGE),
            patch.object(omnivoice, "load_omnivoice", return_value=model) as load,
        ):
            first, empty, failed = batch_omnivoice(SPEC, self.requests(3))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (24000, np.float32, 2))
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        expected = []
        for seed in (43, 44, 45):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call["draw"] for call in model.calls], expected)
        call = model.calls[0]
        self.assertEqual(
            (call["text"], call["language"], call["voice_clone_prompt"]),
            ("Text 0.", "pl", ("prompt", "/ref.wav", "Original.")),
        )
        # The three takes share one reference: it is encoded once.
        self.assertEqual(model.encoded, [("/ref.wav", "Original.")])
        self.assertEqual(call["generation_config"], Config(16, 2.0, 0.1, 5.0, 0.0))

    def test_an_unknown_setting_fails_before_any_take(self):
        spec = {**SPEC, "inference": {"temperature": 0.5}}
        with (
            patch.dict(sys.modules, PACKAGE),
            patch.object(omnivoice, "load_omnivoice", return_value=Model()),
            self.assertRaises(TypeError),
        ):
            batch_omnivoice(spec, self.requests(1))

    def test_no_reference_from_a_checkpoint(self):
        model = Model()
        spec = {**SPEC, "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.dict(sys.modules, PACKAGE),
            patch.object(omnivoice, "load_omnivoice", return_value=model) as load,
            patch.object(omnivoice, "checkpoint_file", return_value="/blob") as fetch,
        ):
            batch_omnivoice(spec, self.requests(1, reference=None))
        self.assertEqual((fetch.call_args.args, load.call_args.args), ((spec,), ("exact", "pinned", "/blob")))
        self.assertIsNone(model.calls[0]["voice_clone_prompt"])
        self.assertEqual(model.encoded, [])

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(omnivoice, "batch_omnivoice", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_omnivoice(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_omnivoice.batch, batch_omnivoice)


if __name__ == "__main__":
    unittest.main()
