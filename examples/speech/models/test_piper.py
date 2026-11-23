import sys
import tempfile
import threading
import types
import unittest
from pathlib import Path
from unittest.mock import patch

import numpy as np

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import piper
from examples.speech.models.piper import batch_piper, load_piper, synthesize_piper

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"length_scale": 1.1}}


class Package:
    """Piper and ONNX Runtime. Takes by text: two sentences (2 + 1 samples), none, a failure."""

    def __init__(self):
        self.seed = None
        self.sessions = []
        self.calls = {}
        self.PiperVoice = self.voice
        self.SynthesisConfig = lambda **settings: settings
        self.SessionOptions = types.SimpleNamespace

    def set_seed(self, seed):
        self.seed = seed

    def InferenceSession(self, weights, sess_options, providers):
        threads = (sess_options.intra_op_num_threads, sess_options.inter_op_num_threads)
        self.sessions.append((weights, self.seed, threads, providers))
        return self.seed

    def voice(self, session, config):
        return types.SimpleNamespace(
            synthesize=lambda text, settings: self.synthesize(session, text, settings)
        )

    def synthesize(self, session, text, settings):
        self.calls[text] = (session, settings)
        if text == "Text 2.":
            raise ValueError("no phonemes")
        sentences = [] if text == "Text 1." else [2, 1]
        return (
            types.SimpleNamespace(audio_float_array=np.full(count, 0.1, np.float32)) for count in sentences
        )


def voices(code):
    return f"/hub/{code}.onnx", types.SimpleNamespace(sample_rate=22050)


class PiperTests(unittest.TestCase):
    def requests(self, count, language="pl", voice=None):
        voice = Voice(parameters={} if voice is None else {"voice": voice})
        return [SynthesisRequest(f"Text {i}.", language, voice, 43 + i, "test") for i in range(count)]

    def batch(self, spec, requests, package):
        with (
            patch.object(piper, "load_piper", return_value=(voices, threading.Lock())) as load,
            patch.dict(sys.modules, {"piper": package, "onnxruntime": package}),
        ):
            return batch_piper(spec, requests), load

    def test_each_take_has_its_seeded_session_its_sentences_joined_or_its_failure(self):
        package = Package()
        (first, empty, failed), load = self.batch(SPEC, self.requests(3), package)
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (22050, np.float32, 3))
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        settings = dict(length_scale=1.1, noise_scale=None, noise_w_scale=None)
        # A take runs on the session created under its seed.
        self.assertEqual(package.calls, {f"Text {i}.": (43 + i, settings) for i in range(3)})
        self.assertEqual(
            sorted(package.sessions),
            [
                ("/hub/pl_PL-gosia-medium.onnx", seed, (1, 1), ["CPUExecutionProvider"])
                for seed in (43, 44, 45)
            ],
        )

    def test_the_voice_is_the_named_one_or_the_language_default(self):
        package = Package()
        requests = self.requests(1) + self.requests(1, "en") + self.requests(1, "pl", "pl_PL-darkman-medium")
        with patch.object(piper, "checkpoint_file", return_value="/step.onnx"):
            _, load = self.batch(SPEC, requests, package)
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/step.onnx"))
        self.assertEqual(
            sorted(weights for weights, *_ in package.sessions),
            [
                "/hub/en_US-lessac-medium.onnx",
                "/hub/pl_PL-darkman-medium.onnx",
                "/hub/pl_PL-gosia-medium.onnx",
            ],
        )

    def load(self, checkpoint):
        """The files of the Polish default voice, and the files downloaded."""
        files = []

        def download(model_id, file, revision):
            files.append((model_id, file, revision))
            path = Path(self.hub.name) / file.rsplit("/", 1)[1]
            path.write_text('{"audio": {"sample_rate": 22050}}')
            return str(path)

        modules = {
            "huggingface_hub": types.SimpleNamespace(hf_hub_download=download),
            "piper": types.ModuleType("piper"),
            "piper.config": types.SimpleNamespace(PiperConfig=types.SimpleNamespace(from_dict=dict)),
        }
        self.hub = tempfile.TemporaryDirectory()
        self.addCleanup(self.hub.cleanup)
        with patch.dict(sys.modules, modules):
            voice, lock = load_piper.__wrapped__("exact", "pinned", checkpoint)
            return voice("pl_PL-gosia-medium"), files

    def test_a_voice_loads_from_the_pinned_revision(self):
        (weights, config), files = self.load(None)
        self.assertEqual(weights, f"{self.hub.name}/pl_PL-gosia-medium.onnx")
        self.assertEqual(config, {"audio": {"sample_rate": 22050}})
        folder = "pl/pl_PL/gosia/medium/pl_PL-gosia-medium.onnx"
        self.assertEqual(files, [("exact", f"{folder}.json", "pinned"), ("exact", folder, "pinned")])

    def test_a_checkpoint_replaces_the_onnx_file(self):
        (weights, _), files = self.load("/step.onnx")
        self.assertEqual(weights, "/step.onnx")
        self.assertEqual(
            [file for _, file, _ in files], ["pl/pl_PL/gosia/medium/pl_PL-gosia-medium.onnx.json"]
        )

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(piper, "batch_piper", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_piper(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_piper.batch, batch_piper)


if __name__ == "__main__":
    unittest.main()
