import unittest
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import kokoro
from examples.speech.models.kokoro import batch_kokoro, synthesize_kokoro

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"speed": 1.5}}


class Pipeline:
    """A pipeline whose takes are two parts of 2 and 3 samples, then nothing."""

    def __init__(self):
        self.calls = []

    def __call__(self, text, **settings):
        self.calls.append(dict(text=text, draw=torch.rand(1).item(), **settings))
        for size in [(2, 3), ()][len(self.calls) - 1]:
            yield SimpleNamespace(audio=torch.full((size,), 0.1))


def requests(count, language="en", **parameters):
    voice = Voice(parameters=parameters)
    return [SynthesisRequest(f"Text {i}.", language, voice, 43 + i, "test") for i in range(count)]


def voice_file(model_id, revision, voice):
    return f"/{model_id}/{revision}/{voice}.pt"


class KokoroTests(unittest.TestCase):
    def test_each_take_has_its_seed_voice_and_failure(self):
        pipeline = Pipeline()
        with (
            patch.object(kokoro, "load_kokoro", return_value=pipeline) as load,
            patch.object(kokoro, "voice_kokoro", voice_file),
        ):
            joined, empty, failed = batch_kokoro(SPEC, requests(2, voice="am_adam") + requests(1, "pl"))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual(
            (joined.sample_rate, joined.samples.dtype, len(joined.samples)), (24000, np.float32, 5)
        )
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        expected = []
        for seed in (43, 44):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call["draw"] for call in pipeline.calls], expected)
        call = pipeline.calls[0]
        self.assertEqual(
            (call["text"], call["voice"], call["speed"]), ("Text 0.", "/exact/pinned/am_adam.pt", 1.5)
        )

    def test_a_cloned_voice_is_spoken_by_the_default_voice_at_speed_1(self):
        pipeline = Pipeline()
        with (
            patch.object(kokoro, "load_kokoro", return_value=pipeline),
            patch.object(kokoro, "voice_kokoro", voice_file),
        ):
            cloned = replace(requests(1)[0], voice=Voice(reference_audio="/ref", reference_text="Said."))
            batch_kokoro({"model_id": "exact", "revision": "pinned"}, [cloned])
        self.assertEqual(
            (pipeline.calls[0]["voice"], pipeline.calls[0]["speed"]), ("/exact/pinned/af_heart.pt", 1)
        )

    def test_checkpoint_row_reaches_the_loader(self):
        spec = {**SPEC, "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.object(kokoro, "checkpoint_file", return_value="/step-1.pth") as fetch,
            patch.object(kokoro, "load_kokoro", return_value=Pipeline()) as load,
            patch.object(kokoro, "voice_kokoro", voice_file),
        ):
            batch_kokoro(spec, requests(1))
        self.assertEqual(fetch.call_args.args, (spec,))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/step-1.pth"))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(kokoro, "batch_kokoro", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_kokoro(SPEC, requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_kokoro.batch, batch_kokoro)


if __name__ == "__main__":
    unittest.main()
