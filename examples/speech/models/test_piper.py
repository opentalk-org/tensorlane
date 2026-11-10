import sys
import types
import unittest
from unittest.mock import patch

import numpy as np

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import piper
from examples.speech.models.piper import batch_piper, load_piper, synthesize_piper

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"length_scale": 1.1}}
PACKAGE = types.SimpleNamespace(SynthesisConfig=lambda **settings: settings)


class Voices:
    """Takes of two sentences (2 + 1 samples), of none, then a failure."""

    config = types.SimpleNamespace(sample_rate=22050)

    def __init__(self):
        self.codes = []
        self.calls = []

    def of(self, code):
        self.codes.append(code)
        return self

    def synthesize(self, text, settings):
        self.calls.append((text, settings))
        if len(self.calls) == 3:
            raise ValueError("no phonemes")
        sentences = [[2, 1], []][len(self.calls) - 1]
        return (
            types.SimpleNamespace(audio_float_array=np.full(count, 0.1, np.float32)) for count in sentences
        )


class PiperTests(unittest.TestCase):
    def requests(self, count, language="pl", voice=None):
        voice = Voice(parameters={} if voice is None else {"voice": voice})
        return [SynthesisRequest(f"Text {i}.", language, voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_sentences_joined_or_its_failure(self):
        voices = Voices()
        with (
            patch.object(piper, "load_piper", return_value=voices.of) as load,
            patch.dict(sys.modules, {"piper": PACKAGE}),
        ):
            first, empty, failed = batch_piper(SPEC, self.requests(3))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (22050, np.float32, 3))
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        self.assertEqual(
            voices.calls[0], ("Text 0.", dict(length_scale=1.1, noise_scale=None, noise_w_scale=None))
        )

    def test_the_voice_is_the_named_one_or_the_language_default(self):
        voices = Voices()
        requests = self.requests(1) + self.requests(1, "en") + self.requests(1, "pl", "pl_PL-darkman-medium")
        with (
            patch.object(piper, "load_piper", return_value=voices.of) as load,
            patch.object(piper, "checkpoint_file", return_value="/step.onnx"),
            patch.dict(sys.modules, {"piper": PACKAGE}),
        ):
            batch_piper(SPEC, requests)
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/step.onnx"))
        self.assertEqual(voices.codes, ["pl_PL-gosia-medium", "en_US-lessac-medium", "pl_PL-darkman-medium"])

    def load(self, checkpoint):
        """What `PiperVoice.load` gets for the Polish default voice, and the files downloaded."""
        files = []

        def download(model_id, file, revision):
            files.append((model_id, file, revision))
            return f"/hub/{file.rsplit('/', 1)[1]}"

        voice = types.SimpleNamespace(load=lambda weights, **options: (weights, options))
        modules = {
            "onnxruntime": types.SimpleNamespace(get_available_providers=lambda: ["CPUExecutionProvider"]),
            "huggingface_hub": types.SimpleNamespace(hf_hub_download=download),
            "piper": types.SimpleNamespace(PiperVoice=voice),
        }
        with patch.dict(sys.modules, modules):
            return load_piper.__wrapped__("exact", "pinned", checkpoint)("pl_PL-gosia-medium"), files

    def test_a_voice_loads_from_the_pinned_revision(self):
        (weights, options), files = self.load(None)
        self.assertEqual(weights, "/hub/pl_PL-gosia-medium.onnx")
        self.assertEqual(options, dict(config_path="/hub/pl_PL-gosia-medium.onnx.json", use_cuda=False))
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
