import unittest
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import hojo_80m
from examples.speech.models.hojo_80m import batch_hojo_80m, load_hojo_80m, synthesize_hojo_80m

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"max_new_tokens": 100}}


class Model:
    """A take of 2 hops, then the 100-token cap."""

    sample_rate = 24000
    istft = SimpleNamespace(hop_length=480)

    def __init__(self):
        self.calls = []

    def generate(self, text, **settings):
        self.calls.append(dict(text=text, **settings))
        return np.full([2, 100][len(self.calls) - 1] * 480, 0.1)


class Hojo80mTests(unittest.TestCase):
    def requests(self, count):
        voice = Voice(reference_audio="/ref.wav", reference_text="Original.")
        return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]

    def test_the_takes_are_the_40m_code_with_the_reference(self):
        model = Model()
        spec = {**SPEC, "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.object(hojo_80m, "load_hojo_80m", return_value=model) as load,
            patch.object(hojo_80m, "checkpoint_file", return_value="/weights.onnx"),
        ):
            first, capped = batch_hojo_80m(spec, self.requests(2))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/weights.onnx"))
        self.assertEqual(
            (first.sample_rate, first.samples.dtype, len(first.samples)), (24000, np.float32, 960)
        )
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertEqual([call["seed"] for call in model.calls], [43, 44])
        call = model.calls[0]
        self.assertEqual(
            (call["text"], call["prompt_speech"], call["prompt_text"]), ("Text 0.", "/ref.wav", "Original.")
        )
        self.assertEqual((call["max_new_tokens"], call["temperature"]), (100, 0.8))

    def test_the_loader_reads_the_80m_runtime(self):
        with patch.object(hojo_80m, "hojo_model", return_value="model") as runtime:
            self.assertEqual(load_hojo_80m("exact", "pinned", None), "model")
        self.assertEqual(runtime.call_args.args, ("Hojo-TTS-Light-80M", "exact", "pinned", None))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(hojo_80m, "batch_hojo_80m", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_hojo_80m(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_hojo_80m.batch, batch_hojo_80m)


if __name__ == "__main__":
    unittest.main()
