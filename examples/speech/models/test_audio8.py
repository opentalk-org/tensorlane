import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

import numpy as np

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models.audio8 import synthesize_audio8


class Audio8Tests(unittest.TestCase):
    def request(self):
        return SynthesisRequest(
            "Hello.", "en", Voice(reference_audio="/ref.wav", reference_text="Original."), 43, "test"
        )

    def test_uses_reference_seed_and_combines_generated_audio(self):
        model = Mock()
        model.generate.return_value = iter(
            [
                SimpleNamespace(audio=np.array([0.1, 0.2]), sample_rate=44100, token_count=2),
                SimpleNamespace(audio=np.array([0.3]), sample_rate=44100, token_count=1),
            ]
        )
        with patch("examples.speech.models.audio8.load_audio8", return_value=model):
            audio = synthesize_audio8({"model_id": "exact", "revision": "pinned"}, self.request())
        self.assertEqual(audio.sample_rate, 44100)
        np.testing.assert_allclose(audio.samples, [0.1, 0.2, 0.3])
        kwargs = model.generate.call_args.kwargs
        self.assertEqual(
            (kwargs["ref_audio"], kwargs["ref_text"], kwargs["seed"]), ("/ref.wav", "Original.", 43)
        )
        self.assertEqual(kwargs["temperature"], 0.7)

    def test_token_cap_is_recorded_as_generation_failure(self):
        model = Mock()
        model.generate.return_value = iter(
            [SimpleNamespace(audio=np.ones(2), sample_rate=44100, token_count=1024)]
        )
        with (
            patch("examples.speech.models.audio8.load_audio8", return_value=model),
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_audio8({"model_id": "exact", "revision": "pinned"}, self.request())


if __name__ == "__main__":
    unittest.main()
