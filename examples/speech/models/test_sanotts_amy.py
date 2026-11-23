import json
import shutil
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest.mock import patch

import numpy as np

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import sanotts_amy
from examples.speech.models.sanotts_amy import batch_sanotts_amy, load_sanotts_amy, synthesize_sanotts_amy

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"duration_length_scale": 1.2}}


class Model:
    """Takes of 2 samples, nothing, then a failure."""

    def __init__(self):
        self.calls = []

    def synthesize(self, text, **settings):
        self.calls.append(dict(text=text, **settings))
        if len(self.calls) == 3:
            raise ValueError("no phonemes")
        samples = np.full([2, 0][len(self.calls) - 1], 0.1, dtype=np.float32)
        return types.SimpleNamespace(audio=samples, sample_rate=22050)


class SanoTTSAmyTests(unittest.TestCase):
    def requests(self, count):
        return [SynthesisRequest(f"Text {i}.", "en", Voice(), 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_audio_or_failure(self):
        model = Model()
        with patch.object(sanotts_amy, "load_sanotts_amy", return_value=model) as load:
            first, empty, failed = batch_sanotts_amy(SPEC, self.requests(3))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (22050, np.float32, 2))
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        self.assertEqual(model.calls[0], dict(text="Text 0.", duration_length_scale=1.2))

    def test_the_default_setting_and_the_checkpoint_reach_the_model(self):
        model = Model()
        with (
            patch.object(sanotts_amy, "load_sanotts_amy", return_value=model) as load,
            patch.object(sanotts_amy, "checkpoint_file", return_value="/step.bin"),
        ):
            batch_sanotts_amy({"model_id": "exact", "revision": "pinned"}, self.requests(1))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/step.bin"))
        self.assertEqual(model.calls[0]["duration_length_scale"], None)

    def load(self, checkpoint):
        """The folder the loader hands to sanotts, and its manifest, over a fake snapshot."""
        with tempfile.TemporaryDirectory() as snapshot:
            package = Path(snapshot, "amy-en-1p46m")
            package.mkdir()
            manifest = {"weights_file": "weights.fp16.bin", "weights_size_bytes": 9, "weights_sha256": "abc"}
            (package / "manifest.json").write_text(json.dumps(manifest | {"sample_rate": 22050}))
            (package / "piper-phoneme-config.json").write_text("{}")
            download = types.SimpleNamespace(snapshot_download=lambda *args, **pinned: snapshot)
            sanotts = types.SimpleNamespace(Synthesizer=lambda voice_dir: Path(voice_dir))
            with patch.dict(sys.modules, {"huggingface_hub": download, "sanotts": sanotts}):
                folder = load_sanotts_amy.__wrapped__("exact", "pinned", checkpoint)
            links = sorted(file.name for file in folder.iterdir() if file.is_symlink())
            manifest = json.loads((folder / "manifest.json").read_text())
            if folder != package:
                shutil.rmtree(folder)
            return folder == package, manifest, links

    def test_the_published_package_loads_as_it_is(self):
        published, manifest, _ = self.load(None)
        self.assertTrue(published)
        self.assertEqual(manifest["weights_sha256"], "abc")

    def test_a_checkpoint_replaces_the_weights_file(self):
        published, manifest, links = self.load("/step.bin")
        self.assertFalse(published)
        self.assertEqual(
            manifest,
            {
                "weights_file": "/step.bin",
                "weights_size_bytes": -1,
                "weights_sha256": None,
                "sample_rate": 22050,
            },
        )
        self.assertEqual(links, ["piper-phoneme-config.json"])

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(
                sanotts_amy, "batch_sanotts_amy", return_value=[GenerationLimitError("cap")]
            ) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_sanotts_amy(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_sanotts_amy.batch, batch_sanotts_amy)


if __name__ == "__main__":
    unittest.main()
