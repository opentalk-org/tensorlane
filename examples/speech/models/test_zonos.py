import sys
import unittest
from types import ModuleType, SimpleNamespace
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import zonos
from examples.speech.models.zonos import batch_zonos, synthesize_zonos

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"max_new_tokens": 5}}


class Model:
    """Takes of 2 frames of 3 samples, the 5-frame cap, nothing, then a failure."""

    device = "cpu"

    def __init__(self):
        self.calls = []
        self.autoencoder = SimpleNamespace(
            sampling_rate=44100, decode=lambda codes: torch.zeros(1, 1, codes.shape[-1] * 3)
        )

    def prepare_conditioning(self, conditioning):
        return conditioning

    def generate(self, conditioning, **settings):
        self.calls.append(dict(conditioning=conditioning, draw=torch.rand(1).item(), **settings))
        if len(self.calls) == 4:
            raise AssertionError("Please pick a supported language")
        return torch.zeros(1, 9, [2, 5, 0][len(self.calls) - 1], dtype=torch.long)


class ZonosTests(unittest.TestCase):
    def setUp(self):
        conditioning = ModuleType("zonos.conditioning")
        conditioning.make_cond_dict = lambda **inputs: inputs
        patcher = patch.dict(sys.modules, {"zonos": ModuleType("zonos"), "zonos.conditioning": conditioning})
        patcher.start()
        self.addCleanup(patcher.stop)

    def requests(self, count, reference="/ref.wav", language="pl"):
        voice = Voice(reference_audio=reference, reference_text="Original.")
        return [SynthesisRequest(f"Text {i}.", language, voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_reference_and_failure(self):
        model = Model()
        with (
            patch.object(zonos, "load_zonos", return_value=model) as load,
            patch.object(zonos, "_speaker", return_value="embedding") as speaker,
        ):
            first, capped, empty, failed = batch_zonos(SPEC, self.requests(4))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual(speaker.call_args.args, (model, "/ref.wav"))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (44100, np.float32, 6))
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, AssertionError)
        expected = []
        for seed in (43, 44, 45, 46):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call["draw"] for call in model.calls], expected)
        call = model.calls[0]
        self.assertEqual(
            call["conditioning"],
            {"text": "Text 0.", "language": "pl", "speaker": "embedding", "device": "cpu"},
        )
        self.assertEqual((call["max_new_tokens"], call["cfg_scale"]), (5, 2.0))
        self.assertEqual((call["sampling_params"], call["progress_bar"]), ({"min_p": 0.1}, False))

    def test_english_without_a_reference_and_a_checkpoint(self):
        spec = {"model_id": "exact", "revision": "pinned", "checkpoint": {"project": "tts", "id": "step-1"}}
        model = Model()
        with (
            patch.object(zonos, "checkpoint_file", return_value="/blob.safetensors") as fetch,
            patch.object(zonos, "load_zonos", return_value=model) as load,
        ):
            batch_zonos(spec, self.requests(1, reference=None, language="en"))
        self.assertEqual(fetch.call_args.args, (spec,))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/blob.safetensors"))
        call = model.calls[0]
        self.assertEqual((call["conditioning"]["language"], call["conditioning"]["speaker"]), ("en-us", None))
        self.assertEqual(call["max_new_tokens"], 2580)

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(zonos, "batch_zonos", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_zonos(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_zonos.batch, batch_zonos)


if __name__ == "__main__":
    unittest.main()
