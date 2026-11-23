import unittest

from examples.speech.benchmark.types import GenerationLimitError
from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, take


class CheckpointTests(unittest.TestCase):
    def test_a_spec_gives_its_checkpoint_file_or_none(self):
        self.assertIsNone(checkpoint_file({"model_id": "m", "revision": "r"}))
        self.assertEqual(checkpoint_file({"checkpoint": "/blobs/weights"}), "/blobs/weights")


class TakeTests(unittest.TestCase):
    def test_a_take_is_mono_float32_audio_or_its_failure(self):
        audio = take("Model", [[0.5, -0.5]], 24000)
        self.assertEqual(
            (audio.samples.dtype.name, audio.samples.shape, audio.sample_rate), ("float32", (2,), 24000)
        )
        self.assertIsInstance(take("Model", [0.5], 24000, capped=True), GenerationLimitError)
        empty = take("Model", [], 24000)
        self.assertEqual((type(empty), str(empty)), (RuntimeError, "Model returned no audio"))

    def test_a_failed_take_does_not_stop_the_others(self):
        def generate(request):
            if request == 2:
                raise ValueError("bad")
            return request * 10

        first, failed, last = each([1, 2, 3], generate)
        self.assertEqual((first, last), (10, 30))
        self.assertIsInstance(failed, ValueError)


if __name__ == "__main__":
    unittest.main()
