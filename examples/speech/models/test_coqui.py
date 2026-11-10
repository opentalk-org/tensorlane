import unittest
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import coqui
from examples.speech.models.coqui import batch_coqui, synthesize_coqui

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"temperature": 0.6}}


class Model:
    """Takes of 2 samples, the 10 s cap of 100 codes, nothing, then a failure."""

    config = SimpleNamespace(audio=SimpleNamespace(sample_rate=1000, output_sample_rate=2000))
    gpt = SimpleNamespace(max_gen_mel_tokens=102, code_stride_len=100)

    def __init__(self):
        self.calls = []

    def synthesize(self, text, **settings):
        self.calls.append(dict(text=text, draw=torch.rand(1).item(), **settings))
        if len(self.calls) == 4:
            raise AssertionError("Language xx is not supported")
        return {"wav": np.full([2, 20000, 0][len(self.calls) - 1], 0.1)}


class CoquiTests(unittest.TestCase):
    def requests(self, count):
        voice = Voice(reference_audio="/ref.wav", reference_text="Original.")
        return [SynthesisRequest(f"Text {i}.", "pl", voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_reference_and_failure(self):
        model = Model()
        with patch.object(coqui, "load_coqui", return_value=model) as load:
            first, capped, empty, failed = batch_coqui(SPEC, self.requests(4))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (2000, np.float32, 2))
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, AssertionError)
        expected = []
        for seed in (43, 44, 45, 46):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call["draw"] for call in model.calls], expected)
        call = model.calls[0]
        self.assertEqual((call["text"], call["language"], call["speaker_wav"]), ("Text 0.", "pl", "/ref.wav"))
        self.assertEqual((call["temperature"], call["repetition_penalty"]), (0.6, 5.0))

    def test_a_take_below_the_cap_is_kept(self):
        model = Model()
        model.synthesize = lambda text, **settings: {"wav": np.full(19999, 0.1)}
        with patch.object(coqui, "load_coqui", return_value=model):
            (audio,) = batch_coqui(SPEC, self.requests(1))
        self.assertEqual(len(audio.samples), 19999)

    def test_a_checkpoint_reaches_the_loader(self):
        with (
            patch.object(coqui, "load_coqui", return_value=Model()) as load,
            patch.object(coqui, "checkpoint_file", return_value="/weights") as fetch,
        ):
            batch_coqui(SPEC, [])
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/weights"))
        fetch.assert_called_once_with(SPEC)

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(coqui, "batch_coqui", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_coqui(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_coqui.batch, batch_coqui)


if __name__ == "__main__":
    unittest.main()
