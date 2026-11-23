import unittest
from unittest.mock import patch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import longcat_3p5b
from examples.speech.models.longcat_3p5b import batch_longcat_3p5b, load_longcat_3p5b, synthesize_longcat_3p5b

SPEC = {"model_id": "exact", "revision": "pinned"}


class LongCat3p5BTests(unittest.TestCase):
    def test_the_code_of_the_small_model_runs_these_weights(self):
        with patch.object(longcat_3p5b, "batch_longcat_1b", return_value=["audio"]) as batch:
            self.assertEqual(batch_longcat_3p5b(SPEC, ["request"]), ["audio"])
        self.assertEqual(batch.call_args.args, (SPEC, ["request"]))
        with patch.object(longcat_3p5b, "load_longcat_1b", return_value="model") as load:
            self.assertEqual(load_longcat_3p5b("exact", "pinned", "/model.safetensors"), "model")
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/model.safetensors"))

    def test_one_take_is_a_batch_of_one(self):
        request = SynthesisRequest("Text.", "en", Voice(reference_audio="/ref.wav"), 43, "test")
        with (
            patch.object(
                longcat_3p5b, "batch_longcat_3p5b", return_value=[GenerationLimitError("cap")]
            ) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_longcat_3p5b(SPEC, request)
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_longcat_3p5b.batch, batch_longcat_3p5b)


if __name__ == "__main__":
    unittest.main()
