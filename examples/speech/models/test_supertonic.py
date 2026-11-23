import sys
import threading
import types
import unittest
from unittest.mock import patch

import numpy as np

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import supertonic
from examples.speech.models.supertonic import batch_supertonic, load_supertonic, synthesize_supertonic

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"total_steps": 5}}


class Model:
    """Takes by text: 2 samples, nothing, a failure, 2 samples."""

    sample_rate = 44100

    def __init__(self):
        self.streams = threading.local()
        self.calls = {}

    def get_voice_style(self, voice_name):
        return f"style of {voice_name}"

    def synthesize(self, text, **settings):
        self.calls[text] = dict(draw=self.streams.take.rand(), **settings)
        if text == "Tekst 2.":
            raise ValueError("Found 1 unsupported character(s)")
        return np.full((1, 0 if text == "Tekst 1." else 2), 0.1, np.float32), np.array([0.1])


class SupertonicTests(unittest.TestCase):
    def requests(self, count, voice):
        return [SynthesisRequest(f"Tekst {i}.", "pl", voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_voice_and_failure(self):
        model = Model()
        requests = [*self.requests(4, Voice(parameters={"voice": "F2"}))]
        requests[3] = self.requests(4, Voice())[3]
        with patch.object(supertonic, "load_supertonic", return_value=(model, model.streams)) as load:
            first, empty, failed, default = batch_supertonic(SPEC, requests)
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual(
            (first.sample_rate, first.samples.dtype, first.samples.shape), (44100, np.float32, (2,))
        )
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        self.assertEqual(default.samples.shape, (2,))
        for at, seed in enumerate((43, 44, 45, 46)):
            self.assertEqual(model.calls[f"Tekst {at}."]["draw"], np.random.RandomState(seed).rand())
        call = model.calls["Tekst 0."]
        self.assertEqual((call["voice_style"], call["lang"]), ("style of F2", "pl"))
        self.assertEqual((call["total_steps"], call["speed"]), (5, 1.05))
        self.assertEqual(model.calls["Tekst 3."]["voice_style"], "style of M1")

    def test_the_polish_opening_quotation_mark_is_written_as_the_package_writes_the_others(self):
        model = Model()
        request = SynthesisRequest("Komunikat: „Karta”.", "pl", Voice(), 43, "test")
        with patch.object(supertonic, "load_supertonic", return_value=(model, model.streams)):
            batch_supertonic(SPEC, [request])
        self.assertEqual(list(model.calls), ['Komunikat: "Karta”.'])

    def test_a_checkpoint_reaches_the_loader(self):
        model = Model()
        with (
            patch.object(supertonic, "load_supertonic", return_value=(model, model.streams)) as load,
            patch.object(supertonic, "checkpoint_file", return_value="/weights"),
        ):
            batch_supertonic({**SPEC, "checkpoint": {"id": "row"}}, self.requests(1, Voice()))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/weights"))

    def test_the_engine_draws_its_noise_from_the_stream_of_the_take(self):
        mask = np.array([[[1.0, 1.0, 0.0]]], np.float32)
        engine = types.SimpleNamespace(sample_noisy_latent=lambda duration: (np.zeros((1, 2, 3)), mask))
        options = {}

        def tts(**settings):
            options.update(settings)
            return types.SimpleNamespace(model=engine)

        modules = {
            "huggingface_hub": types.SimpleNamespace(snapshot_download=lambda *args, **kwargs: "/hub"),
            "supertonic": types.SimpleNamespace(TTS=tts),
        }
        with patch.dict(sys.modules, modules):
            model, streams = load_supertonic.__wrapped__("exact", "pinned", None)
        self.assertEqual(
            options,
            dict(
                model="supertonic-3",
                model_dir="/hub",
                auto_download=False,
                intra_op_num_threads=1,
                inter_op_num_threads=1,
            ),
        )
        streams.take = np.random.RandomState(7)
        latent, same_mask = model.model.sample_noisy_latent(np.array([1.0]))
        expected = np.random.RandomState(7).randn(1, 2, 3).astype(np.float32) * mask
        self.assertTrue(np.array_equal(latent, expected))
        self.assertEqual((latent.dtype, same_mask is mask), (np.float32, True))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(supertonic, "batch_supertonic", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_supertonic(SPEC, self.requests(1, Voice())[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_supertonic.batch, batch_supertonic)


if __name__ == "__main__":
    unittest.main()
