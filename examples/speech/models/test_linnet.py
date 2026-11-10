import unittest
from unittest.mock import patch

import numpy as np

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import linnet
from examples.speech.models.linnet import batch_linnet, synthesize_linnet

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"max_frames": 4}}


class Session:
    def __init__(self, frames):
        self.frames = frames

    def prime(self, text):
        self.text = text
        return self

    def __iter__(self):
        return iter([np.full(2, 0.1, dtype=np.float32)] * self.frames)


class Model:
    """Takes of 3 steps, the 4 steps of the cap, no step, then a failure."""

    sample_rate = 24000

    def __init__(self):
        self.calls = []

    def session(self, voice, **settings):
        self.calls.append(dict(voice=voice, **settings))
        if len(self.calls) == 4:
            raise ValueError("voice latents must be 48 wide")
        self.last = Session([3, 4, 0][len(self.calls) - 1])
        return self.last


def requests(count, **parameters):
    voice = Voice(parameters=parameters)
    return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]


class LinnetTests(unittest.TestCase):
    def test_each_take_has_its_seed_voice_cap_and_failure(self):
        model = Model()
        with patch.object(linnet, "load_linnet", return_value=(model, "voice {}".format)) as load:
            first, capped, empty, failed = batch_linnet(SPEC, requests(4, voice="linnet-en-m1"))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (24000, np.float32, 6))
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        self.assertEqual([call["seed"] for call in model.calls], [43, 44, 45, 46])
        self.assertEqual(
            model.calls[0], dict(voice="voice linnet-en-m1", seed=43, temp=0.3, cfg=2.0, max_frames=4)
        )
        self.assertEqual(model.last.text, "Text 2.")

    def test_default_voice_and_checkpoint(self):
        model = Model()
        spec = {"model_id": "exact", "revision": "pinned", "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.object(linnet, "checkpoint_file", return_value="/step-1.safetensors") as fetch,
            patch.object(linnet, "load_linnet", return_value=(model, "voice {}".format)) as load,
        ):
            batch_linnet(spec, requests(1))
        self.assertEqual(fetch.call_args.args, (spec,))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/step-1.safetensors"))
        self.assertEqual((model.calls[0]["voice"], model.calls[0]["max_frames"]), ("voice linnet-en-f1", 300))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(linnet, "batch_linnet", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_linnet(SPEC, requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_linnet.batch, batch_linnet)


if __name__ == "__main__":
    unittest.main()
