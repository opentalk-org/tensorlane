import shutil
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest.mock import patch

import numpy as np

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import scyllasband
from examples.speech.models.scyllasband import batch_scyllasband, synthesize_scyllasband, with_weights

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"steps": 8, "pace": 0.5}}
PACKAGE = types.SimpleNamespace(
    SynthesisRequest=lambda text, voice, **settings: dict(text=text, voice=voice, **settings)
)


class Model:
    """Takes of 2 samples, nothing, then a failure."""

    def __init__(self):
        self.calls = []

    def synthesize(self, request):
        self.calls.append(request)
        if len(self.calls) == 3:
            raise ValueError("Voice 'gwen' supports de, en_us, es, fr, it, vi; got 'pl'")
        samples = np.full([2, 0][len(self.calls) - 1], 0.1, dtype=np.float32)
        return types.SimpleNamespace(audio=samples, sample_rate=24000)


class ScyllasBandTests(unittest.TestCase):
    def requests(self, count, voice=None):
        voice = voice or Voice(parameters={"voice": "gwen"})
        return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]

    def run_batch(self, spec, requests, checkpoint=None):
        model = Model()
        with (
            patch.object(scyllasband, "load_scyllasband", return_value=model) as load,
            patch.object(scyllasband, "checkpoint_file", return_value=checkpoint),
            patch.dict(sys.modules, {"scyllasband": PACKAGE}),
        ):
            return model, load, batch_scyllasband(spec, requests)

    def test_each_take_has_its_seed_voice_and_failure(self):
        model, load, (first, empty, failed) = self.run_batch(SPEC, self.requests(3))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (24000, np.float32, 2))
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        self.assertEqual([call["seed"] for call in model.calls], [43, 44, 45])
        expected = dict(
            text="Text 0.",
            voice="gwen",
            language="en",
            seed=43,
            steps=8,
            sampler=None,
            temperature=1.0,
            speed=1.0,
            pace=0.5,
        )
        self.assertEqual(model.calls[0], expected)

    def test_default_voice_and_checkpoint(self):
        spec = {"model_id": "exact", "revision": "pinned"}
        model, load, _ = self.run_batch(spec, self.requests(1, Voice()), "/step.tflite")
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/step.tflite"))
        self.assertEqual((model.calls[0]["voice"], model.calls[0]["steps"]), ("tuesday", None))

    def test_a_checkpoint_replaces_the_flow_graphs(self):
        with tempfile.TemporaryDirectory() as bundle:
            for name in (
                "manifest.json",
                "assets/voices.json",
                "litert/vector_estimator.tflite",
                "litert/vocoder.tflite",
            ):
                Path(bundle, name).parent.mkdir(exist_ok=True)
                Path(bundle, name).write_text("")
            folder = with_weights(bundle, "/step.tflite")
            links = {
                file.relative_to(folder).as_posix(): str(file.readlink())
                for file in folder.rglob("*")
                if file.is_symlink()
            }
            shutil.rmtree(folder)
        self.assertEqual(links.pop("litert/vector_estimator.tflite"), "/step.tflite")
        self.assertEqual(
            links,
            {
                name: f"{bundle}/{name}"
                for name in ("manifest.json", "assets/voices.json", "litert/vocoder.tflite")
            },
        )

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(
                scyllasband, "batch_scyllasband", return_value=[GenerationLimitError("cap")]
            ) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_scyllasband(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_scyllasband.batch, batch_scyllasband)


if __name__ == "__main__":
    unittest.main()
