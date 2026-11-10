import sys
import types
import unittest
from unittest.mock import patch

import numpy as np

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import sanotts_heart_nano
from examples.speech.models.sanotts_heart_nano import (
    batch_sanotts_heart_nano,
    load_sanotts_heart_nano,
    synthesize_sanotts_heart_nano,
)

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"duration_length_scale": 0.9}}


class Model:
    """Takes of 2 samples, nothing, then a text over the frontend's token limit."""

    _vocabulary = {"a": 1}
    _max_tokens = 207

    def __init__(self):
        self.calls = []
        self.texts = []

    def phonemize(self, text, *, vocabulary, max_tokens):
        self.texts.append((text, vocabulary, max_tokens))
        if len(self.texts) == 3:
            raise ValueError("208 tokens exceeds max_tokens=207")
        return [0, len(self.texts), 0], ""

    def synthesize_ids(self, ids, **settings):
        self.calls.append(dict(ids=ids, **settings))
        samples = np.full([2, 0][len(self.calls) - 1], 0.1, dtype=np.float32)
        return types.SimpleNamespace(audio=samples, sample_rate=24000)


class SanoTTSHeartNanoTests(unittest.TestCase):
    def requests(self, count):
        return [SynthesisRequest(f"Text {i}.", "en", Voice(), 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_and_failure(self):
        model = Model()
        package = types.SimpleNamespace(nano_g2p=types.SimpleNamespace(phonemize=model.phonemize))
        with (
            patch.object(sanotts_heart_nano, "load_sanotts_heart_nano", return_value=model) as load,
            patch.dict(sys.modules, {"sanotts": package}),
        ):
            first, empty, failed = batch_sanotts_heart_nano(SPEC, self.requests(3))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (24000, np.float32, 2))
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        self.assertEqual(model.texts[0], ("Text 0.", {"a": 1}, 207))
        self.assertEqual(
            model.calls,
            [
                dict(ids=[0, 1, 0], seed=43, duration_length_scale=0.9),
                dict(ids=[0, 2, 0], seed=44, duration_length_scale=0.9),
            ],
        )

    def test_a_checkpoint_replaces_the_decoder_weights_of_the_package(self):
        with patch.object(sanotts_heart_nano, "synthesizer", return_value="model") as synthesizer:
            self.assertEqual(load_sanotts_heart_nano.__wrapped__("exact", "pinned", None), "model")
            load_sanotts_heart_nano.__wrapped__("exact", "pinned", "/step.bin")
        published, replaced = synthesizer.call_args_list
        self.assertEqual(published.args, ("exact", "pinned", "heartnano", "meta.json", None))
        self.assertEqual(replaced.args[4], {"dec": "/step.bin", "dec_bytes": None, "dec_sha256": None})

    def test_the_checkpoint_of_the_spec_reaches_the_loader(self):
        with (
            patch.object(sanotts_heart_nano, "load_sanotts_heart_nano") as load,
            patch.object(sanotts_heart_nano, "checkpoint_file", return_value="/step.bin"),
        ):
            batch_sanotts_heart_nano(SPEC, [])
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/step.bin"))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(
                sanotts_heart_nano, "batch_sanotts_heart_nano", return_value=[GenerationLimitError("cap")]
            ) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_sanotts_heart_nano(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_sanotts_heart_nano.batch, batch_sanotts_heart_nano)


if __name__ == "__main__":
    unittest.main()
