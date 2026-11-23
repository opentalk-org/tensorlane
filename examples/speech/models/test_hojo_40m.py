import io
import sys
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import hojo_40m
from examples.speech.models.hojo_40m import CODE_REVISION, batch_hojo_40m, hojo_model, synthesize_hojo_40m

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"temperature": 0.6, "max_new_tokens": 100}}
RUNTIME = b"""
class HojoTTSLightOnnx:
    def __init__(self, models_dir, provider):
        self.models_dir, self.provider, self.lm = models_dir, provider, "published"

def _build_ort_session(path, provider):
    return (path, provider)
"""


class Model:
    """Takes of 2 hops, the 100-token cap, nothing, then a failure."""

    sample_rate = 24000
    istft = SimpleNamespace(hop_length=480)

    def __init__(self):
        self.calls = []

    def generate(self, text, **settings):
        self.calls.append(dict(text=text, **settings))
        if len(self.calls) == 4:
            raise KeyError("Unknown voice")
        return np.full([2, 100, 0][len(self.calls) - 1] * 480, 0.1)


class Hojo40mTests(unittest.TestCase):
    def requests(self, count):
        voices = [Voice(parameters={"voice": "hojo_zh_f_01"}), Voice()]
        return [SynthesisRequest(f"Text {i}.", "en", voices[min(i, 1)], 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_voice_and_failure(self):
        model = Model()
        with patch.object(hojo_40m, "load_hojo_40m", return_value=model) as load:
            first, capped, empty, failed = batch_hojo_40m(SPEC, self.requests(4))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual(
            (first.sample_rate, first.samples.dtype, len(first.samples)), (24000, np.float32, 960)
        )
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, KeyError)
        self.assertEqual([call["seed"] for call in model.calls], [43, 44, 45, 46])
        self.assertEqual([call["voice"] for call in model.calls[:2]], ["hojo_zh_f_01", "hojo_en_m_02"])
        call = model.calls[0]
        self.assertEqual((call["text"], call["temperature"], call["top_p"]), ("Text 0.", 0.6, 0.95))
        self.assertEqual(call["max_new_tokens"], 100)

    def test_the_runtime_is_the_pinned_file_and_a_checkpoint_replaces_the_language_model(self):
        runtime = SimpleNamespace(get_available_providers=lambda: ["CPUExecutionProvider"])
        hub = SimpleNamespace(snapshot_download=lambda model_id, revision: f"/hub/{model_id}/{revision}")
        with (
            patch.dict(sys.modules, {"onnxruntime": runtime, "huggingface_hub": hub}),
            patch("urllib.request.urlopen", side_effect=lambda url: io.BytesIO(RUNTIME)) as fetch,
        ):
            published = hojo_model("Hojo-TTS-Light-40M", "exact", "pinned", None)
            trained = hojo_model("Hojo-TTS-Light-40M", "exact", "pinned", "/weights.onnx")
        self.assertIn(f"/{CODE_REVISION}/Hojo-TTS-Light-40M/onnx_model.py", fetch.call_args.args[0])
        self.assertEqual(
            (published.models_dir, published.provider, published.lm),
            ("/hub/exact/pinned", "cpu", "published"),
        )
        self.assertEqual(trained.lm, ("/weights.onnx", "cpu"))

    def test_the_checkpoint_reaches_the_loader(self):
        spec = {**SPEC, "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.object(hojo_40m, "load_hojo_40m", return_value=Model()) as load,
            patch.object(hojo_40m, "checkpoint_file", return_value="/weights.onnx") as fetch,
        ):
            batch_hojo_40m(spec, self.requests(1))
        self.assertEqual(fetch.call_args.args, (spec,))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/weights.onnx"))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(hojo_40m, "batch_hojo_40m", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_hojo_40m(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_hojo_40m.batch, batch_hojo_40m)


if __name__ == "__main__":
    unittest.main()
