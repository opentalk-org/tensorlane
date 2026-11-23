import unittest
from unittest.mock import patch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import auk_flash
from examples.speech.models.auk_flash import batch_auk_flash, load_auk_flash, synthesize_auk_flash

SPEC = {"model_id": "exact", "revision": "pinned", "checkpoint": {"id": "row"}}


class AukFlashTests(unittest.TestCase):
    def requests(self, count):
        voice = Voice(reference_audio="/ref.wav", reference_text="Original.")
        return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]

    def test_batch_is_the_auk_batch(self):
        requests = self.requests(2)
        with patch.object(auk_flash, "batch_auk", return_value=["a", "b"]) as batch:
            self.assertEqual(batch_auk_flash(SPEC, requests), ["a", "b"])
        self.assertEqual(batch.call_args.args, (SPEC, requests))

    def test_loader_is_the_auk_loader(self):
        with patch.object(auk_flash, "load_auk", return_value="loaded") as load:
            self.assertEqual(load_auk_flash("exact", "pinned", "/row.safetensors"), "loaded")
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/row.safetensors"))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(auk_flash, "batch_auk_flash", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_auk_flash(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_auk_flash.batch, batch_auk_flash)


if __name__ == "__main__":
    unittest.main()
