import unittest
from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import higgs_v3
from examples.speech.models.higgs_v3 import batch_higgs_v3, synthesize_higgs_v3

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"temperature": 0.6}}


class Model:
    """Per text: 2 samples, the 1024-token cap, nothing; a batch holding "Text 3." fails."""

    def __init__(self):
        self.calls, self.seeds = [], []

    def batch_generate(self, texts, **settings):
        self.calls.append(dict(texts=texts, **settings))
        if "Text 3." in texts:
            raise ValueError("ref_text must have the same length as ref_audio/ref_audio_codes")
        takes = {"Text 0.": (2, 9), "Text 1.": (2, 1024), "Text 2.": (0, 1)}
        for index in reversed(range(len(texts))):
            samples, tokens = takes[texts[index]]
            yield SimpleNamespace(
                audio=np.full(samples, 0.1), sample_rate=24000, token_count=tokens, sequence_idx=index
            )

    @contextmanager
    def seeded(self, model, seeds):
        self.seeds.append(seeds)
        yield


class HiggsV3Tests(unittest.TestCase):
    def requests(self, count, reference="/ref.wav"):
        voice = Voice(reference_audio=reference, reference_text="Original.")
        return [SynthesisRequest(f"Text {i}.", "pl", voice, 43 + i, "test") for i in range(count)]

    def run_batch(self, model, spec, requests):
        with (
            patch.object(higgs_v3, "load_higgs_v3", return_value=model) as load,
            patch.object(higgs_v3, "_seeded", model.seeded),
        ):
            return load, batch_higgs_v3(spec, requests)

    def test_takes_run_as_one_batch_each_from_its_seed(self):
        model = Model()
        load, (first, capped, empty) = self.run_batch(model, SPEC, self.requests(3))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (24000, np.float32, 2))
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIs(type(empty), RuntimeError)
        self.assertEqual(model.seeds, [[43, 44, 45]])
        (call,) = model.calls
        self.assertEqual(call["texts"], ["Text 0.", "Text 1.", "Text 2."])
        self.assertEqual((call["ref_audios"], call["ref_texts"]), (["/ref.wav"] * 3, ["Original."] * 3))
        self.assertEqual((call["temperature"], call["top_k"], call["max_new_tokens"]), (0.6, 50, 1024))

    def test_a_failed_batch_runs_again_take_by_take(self):
        model = Model()
        _, (first, capped, empty, failed) = self.run_batch(model, SPEC, self.requests(4))
        self.assertEqual(len(first.samples), 2)
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        self.assertEqual(model.seeds, [[43, 44, 45, 46], [43], [44], [45], [46]])

    def test_no_reference_and_a_checkpoint(self):
        model = Model()
        spec = {**SPEC, "checkpoint": {"project": "tts", "id": "step-1"}}
        with patch.object(higgs_v3, "checkpoint_file", return_value="/weights.safetensors") as fetch:
            load, _ = self.run_batch(model, spec, self.requests(1, reference=None))
        self.assertEqual(fetch.call_args.args, (spec,))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/weights.safetensors"))
        self.assertEqual((model.calls[0]["ref_audios"], model.calls[0]["ref_texts"]), ([None], [None]))
        self.assertEqual(self.run_batch(model, SPEC, [])[1], [])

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
