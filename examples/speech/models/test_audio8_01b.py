import unittest
from unittest.mock import patch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import audio8_01b
from examples.speech.models.audio8_01b import batch_audio8_01b, load_audio8_01b, synthesize_audio8_01b

SPEC = {"model_id": "exact", "revision": "pinned", "checkpoint": {"id": "row"}, "inference": {"top_k": 20}}


class Audio8Preview01bTests(unittest.TestCase):
    def requests(self, count):
        voice = Voice(reference_audio="/ref.wav", reference_text="Original.")
        return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]

    def test_batch_is_the_realistic_batch_with_this_models_defaults(self):
        requests = self.requests(2)
        with patch.object(audio8_01b, "batch_audio8_transformers", return_value=["a", "b"]) as batch:
            self.assertEqual(batch_audio8_01b(SPEC, requests), ["a", "b"])
        spec, passed = batch.call_args.args
        self.assertIs(passed, requests)
        self.assertEqual(
            spec,
            {**SPEC, "inference": dict(max_new_tokens=1024, temperature=0.7, top_p=0.9, top_k=20)},
        )

    def test_loader_is_the_realistic_loader(self):
        with patch.object(audio8_01b, "load_audio8_realistic", return_value="loaded") as load:
            self.assertEqual(load_audio8_01b("exact", "pinned", "/row.safetensors"), "loaded")
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/row.safetensors"))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(audio8_01b, "batch_audio8_01b", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_audio8_01b(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_audio8_01b.batch, batch_audio8_01b)


if __name__ == "__main__":
    unittest.main()
