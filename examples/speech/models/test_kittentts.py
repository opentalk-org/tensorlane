import json
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest.mock import patch

import numpy as np

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import kittentts
from examples.speech.models.kittentts import batch_kittentts, kitten_onnx, synthesize_kittentts

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"speed": 1.2}}


class Model:
    """Takes of 2 samples, nothing, then a failure; a text of 600 letters is 602 tokens."""

    def __init__(self):
        self.calls = []

    def _prepare_inputs(self, text, voice, speed):
        return {"input_ids": np.zeros((1, len(text) + 2), dtype=np.int64)}

    def generate(self, text, **settings):
        self.calls.append(dict(text=text, **settings))
        if len(self.calls) == 3:
            raise ValueError("Voice 'nobody' not available")
        return np.full([2, 0][len(self.calls) - 1], 0.1, dtype=np.float64)


def requests(count, **parameters):
    voice = Voice(parameters=parameters)
    return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]


class KittenTTSTests(unittest.TestCase):
    def test_each_take_has_its_voice_settings_and_failure(self):
        model = Model()
        with patch.object(kittentts, "load_kittentts", return_value=model) as load:
            first, empty, failed = batch_kittentts(SPEC, requests(3, voice="expr-voice-3-f"))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (24000, np.float32, 2))
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        self.assertEqual(model.calls[0], dict(text="Text 0.", voice="expr-voice-3-f", speed=1.2))

    def test_default_voice_and_speed(self):
        model = Model()
        with patch.object(kittentts, "load_kittentts", return_value=model):
            batch_kittentts({"model_id": "exact", "revision": "pinned"}, requests(1))
        self.assertEqual(model.calls, [dict(text="Text 0.", voice="expr-voice-2-m", speed=1.0)])

    def test_a_text_past_the_graphs_positions_is_a_take_at_the_cap(self):
        model = Model()
        long = SynthesisRequest("a" * 511, "en", Voice(), 1, "test")
        fits = SynthesisRequest("a" * 510, "en", Voice(), 1, "test")
        with patch.object(kittentts, "load_kittentts", return_value=model):
            capped, spoken = batch_kittentts(SPEC, [long, fits])
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertEqual(len(spoken.samples), 2)
        self.assertEqual([call["text"] for call in model.calls], ["a" * 510])

    def test_checkpoint_row_reaches_the_loader(self):
        spec = {**SPEC, "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.object(kittentts, "checkpoint_file", return_value="/step-1.onnx") as fetch,
            patch.object(kittentts, "load_kittentts", return_value=Model()) as load,
        ):
            batch_kittentts(spec, requests(1))
        self.assertEqual(fetch.call_args.args, (spec,))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/step-1.onnx"))

    def test_loader_pins_the_revision_and_a_checkpoint_replaces_the_onnx_file(self):
        with tempfile.TemporaryDirectory() as directory:
            config = {"voices": "voices.npz", "speed_priors": {"a": 0.8}, "voice_aliases": {"Jasper": "a"}}
            Path(directory, "config.json").write_text(json.dumps(config))
            downloads = []

            def download(model_id, name, revision):
                downloads.append((model_id, name, revision))
                return str(Path(directory, name))

            package = types.ModuleType("kittentts.onnx_model")
            package.KittenTTS_1_Onnx = lambda **arguments: types.SimpleNamespace(**arguments)
            runtime = types.ModuleType("onnxruntime")
            runtime.SessionOptions = types.SimpleNamespace
            runtime.InferenceSession = lambda path, options: (path, options.intra_op_num_threads)
            modules = {
                "kittentts": types.ModuleType("kittentts"),
                "kittentts.onnx_model": package,
                "onnxruntime": runtime,
            }
            with patch.dict(sys.modules, modules), patch("huggingface_hub.hf_hub_download", download):
                published = kitten_onnx("exact", "pinned", None, "model.onnx")
                trained = kitten_onnx("exact", "pinned", "/step-1.onnx", "model.onnx")
            self.assertEqual(published.model_path, str(Path(directory, "model.onnx")))
            self.assertEqual(published.voices_path, str(Path(directory, "voices.npz")))
            self.assertEqual((published.speed_priors, published.voice_aliases), ({"a": 0.8}, {"Jasper": "a"}))
            self.assertEqual(published.session, (published.model_path, kittentts.THREADS))
            self.assertEqual(trained.session, ("/step-1.onnx", kittentts.THREADS))
            self.assertEqual({revision for _, _, revision in downloads}, {"pinned"})
            self.assertEqual(
                downloads[:3],
                [("exact", name, "pinned") for name in ("config.json", "model.onnx", "voices.npz")],
            )

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(kittentts, "batch_kittentts", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_kittentts(SPEC, requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_kittentts.batch, batch_kittentts)


if __name__ == "__main__":
    unittest.main()
