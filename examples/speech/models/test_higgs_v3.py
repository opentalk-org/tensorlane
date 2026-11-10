import unittest
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import higgs_v3
from examples.speech.models.higgs_v3 import batch_higgs_v3, synthesize_higgs_v3

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"temperature": 0.6}}


class Model:
    """Takes of 2 samples, the 1024-token cap, nothing, then a failure."""

    def __init__(self):
        self.calls = []

    def generate(self, text, **settings):
        self.calls.append(dict(text=text, **settings))
        if len(self.calls) == 4:
            raise ValueError("ref_text must have the same length as ref_audio/ref_audio_codes")
        samples, tokens = [(2, 9), (2, 1024), (0, 1)][len(self.calls) - 1]
        yield SimpleNamespace(audio=np.full(samples, 0.1), sample_rate=24000, token_count=tokens)


class HiggsV3Tests(unittest.TestCase):
    def requests(self, count, reference="/ref.wav"):
        voice = Voice(reference_audio=reference, reference_text="Original.")
        return [SynthesisRequest(f"Text {i}.", "pl", voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_reference_and_failure(self):
        model = Model()
        with patch.object(higgs_v3, "load_higgs_v3", return_value=model) as load:
            first, capped, empty, failed = batch_higgs_v3(SPEC, self.requests(4))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (24000, np.float32, 2))
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        self.assertEqual([call["seed"] for call in model.calls], [43, 44, 45, 46])
        call = model.calls[0]
        self.assertEqual(
            (call["text"], call["ref_audio"], call["ref_text"]), ("Text 0.", "/ref.wav", "Original.")
        )
        self.assertEqual((call["temperature"], call["top_k"], call["max_new_tokens"]), (0.6, 50, 1024))

    def test_no_reference_and_a_checkpoint(self):
        model = Model()
        spec = {**SPEC, "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.object(higgs_v3, "load_higgs_v3", return_value=model) as load,
            patch.object(higgs_v3, "checkpoint_file", return_value="/weights.safetensors") as fetch,
        ):
            batch_higgs_v3(spec, self.requests(1, reference=None))
        self.assertEqual(fetch.call_args.args, (spec,))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/weights.safetensors"))
        self.assertEqual((model.calls[0]["ref_audio"], model.calls[0]["ref_text"]), (None, None))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(higgs_v3, "batch_higgs_v3", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_higgs_v3(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_higgs_v3.batch, batch_higgs_v3)


if __name__ == "__main__":
    unittest.main()
