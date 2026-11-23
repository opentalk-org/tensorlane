import unittest
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import qwentts_06b
from examples.speech.models.qwentts_06b import batch_qwentts_06b, synthesize_qwentts_06b

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"temperature": 0.6, "max_new_tokens": 10}}


class Graph:
    cache_position = torch.tensor([300])


class Model:
    """Takes of 2 samples, the 10-token cap, the end of the static cache, no token, then a failure."""

    max_seq_len = 2048

    def __init__(self):
        self.calls = []
        self.talker_graph = Graph()

    def generate_custom_voice(self, text, **settings):
        self.calls.append(dict(text=text, draw=torch.rand(1).item(), **settings))
        if len(self.calls) == 5:
            raise ValueError("Unsupported speakers: ['nobody']")
        self.talker_graph.cache_position = torch.tensor([2046 if len(self.calls) == 3 else 300])
        return [np.full([2, 9 * 1920, 9, 1][len(self.calls) - 1], 0.1, dtype=np.float32)], 24000


class Qwen06bTests(unittest.TestCase):
    def requests(self, count):
        voice = Voice(parameters={"voice": "aiden"})
        return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_speaker_and_failure(self):
        model = Model()
        with patch.object(qwentts_06b, "load_qwentts_06b", return_value=model) as load:
            first, capped, full, empty, failed = batch_qwentts_06b(SPEC, self.requests(5))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (24000, np.float32, 2))
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIsInstance(full, GenerationLimitError)
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        expected = []
        for seed in (43, 44, 45, 46, 47):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call["draw"] for call in model.calls], expected)
        call = model.calls[0]
        self.assertEqual((call["text"], call["speaker"], call["language"]), ("Text 0.", "aiden", "English"))
        self.assertEqual((call["temperature"], call["top_k"], call["max_new_tokens"]), (0.6, 50, 10))
        self.assertTrue(call["non_streaming_mode"])

    def test_default_speaker_and_checkpoint(self):
        model = Model()
        request = SynthesisRequest("Text.", "en", Voice(), 7, "test")
        with (
            patch.object(qwentts_06b, "load_qwentts_06b", return_value=model) as load,
            patch.object(qwentts_06b, "checkpoint_file", return_value="/step.safetensors"),
        ):
            (audio,) = batch_qwentts_06b({"model_id": "exact", "revision": "pinned"}, [request])
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/step.safetensors"))
        self.assertEqual(len(audio.samples), 2)
        call = model.calls[0]
        self.assertEqual((call["speaker"], call["temperature"], call["max_new_tokens"]), ("ryan", 0.9, 2048))

    def test_a_language_the_model_does_not_speak_fails_its_take(self):
        with patch.object(qwentts_06b, "load_qwentts_06b", return_value=Model()):
            (failed,) = batch_qwentts_06b(SPEC, [SynthesisRequest("Tekst.", "pl", Voice(), 1, "test")])
        self.assertIsInstance(failed, KeyError)

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(
                qwentts_06b, "batch_qwentts_06b", return_value=[GenerationLimitError("cap")]
            ) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_qwentts_06b(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_qwentts_06b.batch, batch_qwentts_06b)


if __name__ == "__main__":
    unittest.main()
