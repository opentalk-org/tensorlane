import unittest
from unittest.mock import patch

import numpy as np

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import kittentts08
from examples.speech.models.kittentts08 import batch_kittentts08, load_kittentts08, synthesize_kittentts08

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"clean_text": True}}


class Model:
    def __init__(self):
        self.calls = []

    def generate(self, text, **settings):
        self.calls.append(dict(text=text, **settings))
        return np.full(3, 0.1, dtype=np.float32)


def requests(count, **parameters):
    voice = Voice(parameters=parameters)
    return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]


class KittenTTS08Tests(unittest.TestCase):
    def test_takes_run_through_the_shared_code_with_the_0_8_voice_and_settings(self):
        model = Model()
        with patch.object(kittentts08, "load_kittentts08", return_value=model) as load:
            first, second = batch_kittentts08(SPEC, requests(1) + requests(1, voice="Luna"))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, len(first.samples), len(second.samples)), (24000, 3, 3))
        self.assertEqual(model.calls[0], dict(text="Text 0.", voice="Jasper", speed=1.0, clean_text=True))
        self.assertEqual(model.calls[1]["voice"], "Luna")

    def test_loader_reads_the_0_8_onnx_file_or_the_checkpoint(self):
        with (
            patch.object(kittentts08, "checkpoint_file", return_value="/step-1.onnx"),
            patch.object(kittentts08, "kitten_onnx", return_value=Model()) as onnx,
        ):
            batch_kittentts08({**SPEC, "model_id": "delegated", "checkpoint": {"id": "step-1"}}, requests(1))
        self.assertEqual(
            onnx.call_args.args, ("delegated", "pinned", "/step-1.onnx", "kitten_tts_nano_v0_8.onnx")
        )
        load_kittentts08.cache_clear()

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(
                kittentts08, "batch_kittentts08", return_value=[GenerationLimitError("cap")]
            ) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_kittentts08(SPEC, requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_kittentts08.batch, batch_kittentts08)


if __name__ == "__main__":
    unittest.main()
