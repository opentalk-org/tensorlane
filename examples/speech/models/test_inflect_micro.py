import os
import sys
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import inflect_micro
from examples.speech.models.inflect_micro import batch_inflect_micro, inflect_model, synthesize_inflect_micro

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"speed": 1.2}}


class Model:
    """Takes of 2 samples, nothing, then a failure."""

    def __init__(self):
        self.calls = []

    def synthesize(self, text, **settings):
        self.calls.append(dict(text=text, **settings))
        if len(self.calls) == 3:
            raise ValueError("The text frontend produced no speakable tokens.")
        return 24000, np.full([2, 0][len(self.calls) - 1], 0.1, dtype=np.float32)


class InflectMicroTests(unittest.TestCase):
    def requests(self, count):
        return [SynthesisRequest(f"Text {i}.", "en", Voice(), 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_settings_and_failure(self):
        model = Model()
        with patch.object(inflect_micro, "load_inflect_micro", return_value=model) as load:
            first, empty, failed = batch_inflect_micro(SPEC, self.requests(3))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (24000, np.float32, 2))
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        self.assertEqual([call["seed"] for call in model.calls], [43, 44, 45])
        self.assertEqual(model.calls[0], dict(text="Text 0.", seed=43, speed=1.2, variation=0.667))

    def test_the_runtime_is_the_pinned_repository_and_a_checkpoint_replaces_its_weights(self):
        downloads = []

        def snapshot_download(model_id, revision, allow_patterns):
            downloads.append(allow_patterns)
            return f"/hub/{model_id}/{revision}"

        runtime = SimpleNamespace(InflectTTS=lambda weights, device: (weights, device))
        hub = SimpleNamespace(snapshot_download=snapshot_download)
        with (
            patch.dict(sys.modules, {"inference": runtime, "huggingface_hub": hub}),
            patch.object(sys, "path", list(sys.path)),
        ):
            published = inflect_model("exact", "pinned", None)
            self.assertEqual(sys.path[:2], ["/hub/exact/pinned", "/hub/exact/pinned/runtime"])
            weights, device = inflect_model("exact", "pinned", "/weights.pth")
        self.assertEqual(published, ("/hub/exact/pinned", "cuda" if torch.cuda.is_available() else "cpu"))
        self.assertEqual(downloads[0], ["*.py", "config.json", "model.pth"])
        self.assertEqual(os.readlink(f"{weights}/config.json"), "/hub/exact/pinned/config.json")
        self.assertEqual(os.readlink(f"{weights}/model.pth"), "/weights.pth")

    def test_the_checkpoint_reaches_the_loader(self):
        spec = {**SPEC, "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.object(inflect_micro, "load_inflect_micro", return_value=Model()) as load,
            patch.object(inflect_micro, "checkpoint_file", return_value="/weights.pth") as fetch,
        ):
            batch_inflect_micro(spec, self.requests(1))
        self.assertEqual(fetch.call_args.args, (spec,))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/weights.pth"))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(
                inflect_micro, "batch_inflect_micro", return_value=[GenerationLimitError("cap")]
            ) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_inflect_micro(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_inflect_micro.batch, batch_inflect_micro)


if __name__ == "__main__":
    unittest.main()
