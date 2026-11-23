import unittest
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import sopro
from examples.speech.models.sopro import batch_sopro, synthesize_sopro

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"temperature": 0.6, "max_seconds": 2.0}}


class Model:
    """50 tokens a second, so `max_seconds=2.0` is 100 tokens. Takes of 40 tokens, of 100, of
    two segments whose second is capped, of no audio, then a failure."""

    sample_rate = 1000

    def __init__(self):
        self.calls = []

    def _steps(self, seconds):
        return int(seconds * 50)

    def _synthesize_segment(self, tokens):
        return torch.zeros(tokens), torch.zeros((1, tokens))

    def synthesize(self, text, **settings):
        self.calls.append(dict(text=text, draw=torch.rand(1).item(), **settings))
        if len(self.calls) == 5:
            raise ValueError("unsupported language 'pl'")
        for tokens in ([40], [100], [60, 100], [0])[len(self.calls) - 1]:
            self._synthesize_segment(tokens)
        return torch.full(([3, 3, 3, 0][len(self.calls) - 1],), 0.1)


class SoproTests(unittest.TestCase):
    def requests(self, texts):
        voice = Voice(reference_audio="/ref.wav", reference_text="Original.")
        return [SynthesisRequest(text, "en", voice, 43 + i, "test") for i, text in enumerate(texts)]

    def test_each_take_has_its_seed_reference_and_failure(self):
        model = Model()
        texts = ["Text 0.", "Text  1.", "A text of two segments, each capped alone.", "Text 3.", "Text 4."]
        with patch.object(sopro, "load_sopro", return_value=model) as load:
            first, capped, long, empty, failed = batch_sopro(SPEC, self.requests(texts))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (1000, np.float32, 3))
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIsInstance(long, GenerationLimitError)
        self.assertEqual(model._synthesize_segment.__func__, Model._synthesize_segment)
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        expected = []
        for seed in (43, 44, 45, 46, 47):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call["draw"] for call in model.calls], expected)
        call = model.calls[0]
        self.assertEqual((call["text"], call["ref_audio_path"], call["lang"]), ("Text 0.", "/ref.wav", "en"))
        self.assertEqual(
            (call["temperature"], call["top_p"], call["top_k"], call["steps"], call["max_seconds"]),
            (0.6, 0.9, 25, 2, 2.0),
        )

    def test_a_checkpoint_reaches_the_loader(self):
        with (
            patch.object(sopro, "load_sopro", return_value=Model()) as load,
            patch.object(sopro, "checkpoint_file", return_value="/weights"),
        ):
            batch_sopro({**SPEC, "checkpoint": {"id": "row"}}, self.requests(["Text."]))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/weights"))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(sopro, "batch_sopro", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_sopro(SPEC, self.requests(["Text."])[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_sopro.batch, batch_sopro)


if __name__ == "__main__":
    unittest.main()
