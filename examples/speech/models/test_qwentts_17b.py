import unittest
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import qwentts_17b
from examples.speech.models.qwentts_17b import batch_qwentts_17b, synthesize_qwentts_17b

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"top_k": 20}}


class Graph:
    cache_position = torch.tensor([300])


class Model:
    """Takes of 3 samples, at the 2048-token cap, at the end of the static cache, without tokens."""

    max_seq_len = 2048

    def __init__(self):
        self.calls = []
        self.talker_graph = Graph()

    def generate_voice_clone(self, text, **settings):
        self.calls.append(dict(text=text, draw=torch.rand(1).item(), **settings))
        self.talker_graph.cache_position = torch.tensor([2046 if len(self.calls) == 3 else 300])
        return [np.full([3, 2047 * 1920, 9, 1][len(self.calls) - 1], 0.1, dtype=np.float32)], 24000


class Qwen17bTests(unittest.TestCase):
    def requests(self, count):
        voice = Voice(reference_audio="/ref.wav", reference_text="Original.")
        return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]

    def test_each_take_clones_the_reference_from_its_seed(self):
        model = Model()
        with patch.object(qwentts_17b, "load_qwentts_17b", return_value=model) as load:
            first, capped, full, empty = batch_qwentts_17b(SPEC, self.requests(4))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, len(first.samples)), (24000, 3))
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIsInstance(full, GenerationLimitError)
        self.assertIs(type(empty), RuntimeError)
        expected = []
        for seed in (43, 44, 45, 46):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call["draw"] for call in model.calls], expected)
        call = model.calls[0]
        self.assertEqual(
            (call["text"], call["language"], call["ref_audio"], call["ref_text"]),
            ("Text 0.", "English", "/ref.wav", "Original."),
        )
        self.assertEqual((call["non_streaming_mode"], call["temperature"], call["top_k"]), (True, 0.9, 20))

    def test_a_voice_without_a_reference_is_left_to_the_model(self):
        model = Model()
        with patch.object(qwentts_17b, "load_qwentts_17b", return_value=model):
            batch_qwentts_17b(SPEC, [SynthesisRequest("Text.", "en", Voice(), 1, "test")])
        self.assertEqual((model.calls[0]["ref_audio"], model.calls[0]["ref_text"]), (None, ""))

    def test_a_language_the_model_does_not_speak_fails_its_take(self):
        with patch.object(qwentts_17b, "load_qwentts_17b", return_value=Model()):
            (failed,) = batch_qwentts_17b(SPEC, [SynthesisRequest("Tekst.", "pl", Voice(), 1, "test")])
        self.assertIsInstance(failed, KeyError)

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(
                qwentts_17b, "batch_qwentts_17b", return_value=[GenerationLimitError("cap")]
            ) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_qwentts_17b(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_qwentts_17b.batch, batch_qwentts_17b)


if __name__ == "__main__":
    unittest.main()
