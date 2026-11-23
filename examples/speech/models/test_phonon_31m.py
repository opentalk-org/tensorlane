import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest.mock import patch

import numpy as np

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import phonon_31m
from examples.speech.models.phonon_31m import batch_phonon_31m, synthesize_phonon_31m, with_weights

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"cfg_coef": 1.5}}


class Model:
    """Takes of 2 samples, nothing for the second text, a failure for the third."""

    sample_rate = 24000

    def __init__(self):
        self.calls = []
        self.languages = []

    def of(self, language):
        self.languages.append(language)
        return self

    def synth(self, text, **settings):
        self.calls.append(dict(text=text, **settings))
        if text == "Text 2.":
            raise LookupError("no voice named Nobody")
        return np.full(0 if text == "Text 1." else 2, 0.1, dtype=np.float32)


class PhononTests(unittest.TestCase):
    def requests(self, count):
        voice = Voice(parameters={"voice": "Easton"})
        return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_voice_and_failure(self):
        model = Model()
        with patch.object(phonon_31m, "load_phonon_31m", return_value=model.of) as load:
            first, empty, failed = batch_phonon_31m(SPEC, self.requests(3))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual(set(model.languages), {"en"})
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (24000, np.float32, 2))
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, LookupError)
        calls = sorted(model.calls, key=lambda call: call["seed"])
        self.assertEqual([call["seed"] for call in calls], [43, 44, 45])
        self.assertEqual(
            calls[0], dict(text="Text 0.", voice="Easton", seed=43, temperature=0.3, cfg_coef=1.5)
        )

    def test_default_voice_language_and_checkpoint(self):
        model = Model()
        request = SynthesisRequest("Tekst.", "pl", Voice(), 7, "test")
        with (
            patch.object(phonon_31m, "load_phonon_31m", return_value=model.of) as load,
            patch.object(phonon_31m, "checkpoint_file", return_value="/step.safetensors") as checkpoint,
        ):
            batch_phonon_31m(SPEC, [request])
        self.assertEqual(checkpoint.call_args.args, (SPEC,))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/step.safetensors"))
        self.assertEqual((set(model.languages), model.calls[0]["voice"]), ({"pl"}, None))

    def test_the_voice_named_default_is_the_checkpoints_own(self):
        model = Model()
        request = SynthesisRequest("Text.", "en", Voice(parameters={"voice": "default"}), 7, "test")
        with patch.object(phonon_31m, "load_phonon_31m", return_value=model.of):
            batch_phonon_31m(SPEC, [request])
        self.assertIsNone(model.calls[0]["voice"])

    def test_the_loader_sizes_the_thread_pool_before_a_model_loads(self):
        calls = []
        runtime = types.ModuleType("ptts")
        runtime.set_num_threads = lambda threads: calls.append(("threads", threads))
        runtime.available_devices = lambda: ["cpu"]
        runtime.TTS = lambda path, device, lang: calls.append(("model", path, device, lang))
        with (
            patch.dict(sys.modules, {"ptts": runtime}),
            patch("huggingface_hub.snapshot_download", return_value="/published") as download,
        ):
            phonon_31m.load_phonon_31m.__wrapped__("exact", "pinned", None)("en")
        self.assertEqual(download.call_args.kwargs["revision"], "pinned")
        self.assertEqual(calls, [("threads", phonon_31m.THREADS), ("model", "/published", "cpu", "en")])

    def test_a_checkpoint_replaces_the_weights_file(self):
        with tempfile.TemporaryDirectory() as published:
            folder = with_weights(published, "/step.safetensors")
            links = {path.name: str(path.readlink()) for path in folder.iterdir()}
            for path in folder.iterdir():
                path.unlink()
            folder.rmdir()
        self.assertEqual(links.pop("model.safetensors"), "/step.safetensors")
        self.assertEqual(links["config.json"], str(Path(published, "config.json")))
        self.assertEqual(sorted(links), ["config.json", "default-voice.safetensors", "tokenizer.json"])

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(phonon_31m, "batch_phonon_31m", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_phonon_31m(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_phonon_31m.batch, batch_phonon_31m)


if __name__ == "__main__":
    unittest.main()
