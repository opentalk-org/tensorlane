import unittest
from unittest.mock import patch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import miotts_06b
from examples.speech.models.miotts_06b import batch_miotts_06b, load_miotts_06b, synthesize_miotts_06b

SPEC = {"model_id": "exact", "revision": "pinned"}


class MioTTS06BTests(unittest.TestCase):
    def test_the_code_of_the_small_model_runs_these_weights(self):
        with patch.object(miotts_06b, "batch_miotts_01b", return_value=["audio"]) as batch:
            self.assertEqual(batch_miotts_06b(SPEC, ["request"]), ["audio"])
        self.assertEqual(batch.call_args.args, (SPEC, ["request"]))
        with patch.object(miotts_06b, "load_miotts_01b", return_value="model") as load:
            self.assertEqual(load_miotts_06b("exact", "pinned", "/model.safetensors"), "model")
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/model.safetensors"))

    def test_one_take_is_a_batch_of_one(self):
        request = SynthesisRequest("Text.", "en", Voice(reference_audio="/ref.wav"), 43, "test")
        with (
            patch.object(miotts_06b, "batch_miotts_06b", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_miotts_06b(SPEC, request)
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_miotts_06b.batch, batch_miotts_06b)


if __name__ == "__main__":
    unittest.main()
