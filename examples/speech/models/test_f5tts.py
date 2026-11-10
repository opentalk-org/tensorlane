import unittest
from pathlib import Path
from unittest.mock import patch

import numpy as np

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import f5tts
from examples.speech.models.f5tts import batch_f5tts, synthesize_f5tts

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"nfe_step": 16}}


class Model:
    """Takes of 2 samples, of no audio at all, then a failure."""

    def __init__(self):
        self.calls = []

    def infer(self, **settings):
        self.calls.append(settings)
        if len(self.calls) == 3:
            raise FileNotFoundError("/ref.wav")
        return [np.full(2, 0.1), None][len(self.calls) - 1], 24000, None


class F5TtsTests(unittest.TestCase):
    def requests(self, count):
        voice = Voice(reference_audio=Path("/ref.wav"), reference_text="Original.")
        return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_reference_and_failure(self):
        model = Model()
        with patch.object(f5tts, "load_f5tts", return_value=model) as load:
            first, empty, failed = batch_f5tts(SPEC, self.requests(3))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (24000, np.float32, 2))
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, FileNotFoundError)
        self.assertEqual([call["seed"] for call in model.calls], [43, 44, 45])
        call = model.calls[0]
        self.assertEqual(
            (call["ref_file"], call["ref_text"], call["gen_text"]), ("/ref.wav", "Original.", "Text 0.")
        )
        self.assertEqual((call["nfe_step"], call["cfg_strength"], call["speed"]), (16, 2, 1.0))

    def test_a_checkpoint_reaches_the_loader(self):
        with (
            patch.object(f5tts, "load_f5tts", return_value=Model()) as load,
            patch.object(f5tts, "checkpoint_file", return_value="/weights") as fetch,
        ):
            batch_f5tts(SPEC, [])
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/weights"))
        fetch.assert_called_once_with(SPEC)

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(f5tts, "batch_f5tts", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_f5tts(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_f5tts.batch, batch_f5tts)


if __name__ == "__main__":
    unittest.main()
