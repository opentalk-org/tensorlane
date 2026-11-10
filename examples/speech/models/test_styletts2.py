import sys
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import styletts2
from examples.speech.models.styletts2 import batch_styletts2, load_styletts2, synthesize_styletts2

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"diffusion_steps": 10}}


class Model:
    """Takes of 2 samples, nothing, then a failure."""

    def __init__(self):
        self.calls = []

    def inference(self, text, **settings):
        self.calls.append(dict(text=text, draw=torch.rand(1).item(), **settings))
        if len(self.calls) == 3:
            raise ValueError("no phonemes")
        return np.full([2, 0][len(self.calls) - 1], 0.1, np.float64)


class StyleTTS2Tests(unittest.TestCase):
    def requests(self, count, voice=None):
        voice = voice or Voice(reference_audio="/ref.wav", reference_text="Original.")
        return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_reference_and_failure(self):
        model = Model()
        with patch.object(styletts2, "load_styletts2", return_value=model) as load:
            first, empty, failed, default = batch_styletts2(
                SPEC, [*self.requests(3), *self.requests(1, Voice())]
            )
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (24000, np.float32, 2))
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        expected = []
        for seed in (43, 44, 45, 43):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call["draw"] for call in model.calls], expected)
        call = model.calls[0]
        self.assertEqual((call["text"], call["target_voice_path"]), ("Text 0.", "/ref.wav"))
        self.assertEqual(
            (call["alpha"], call["beta"], call["diffusion_steps"], call["embedding_scale"]), (0.3, 0.7, 10, 1)
        )
        self.assertIsNone(model.calls[3]["target_voice_path"])

    def test_a_checkpoint_replaces_the_published_weights(self):
        downloads = []

        def download(repo, file, revision):
            downloads.append((repo, file, revision))
            return f"/hub/{file}"

        modules = {
            "huggingface_hub": SimpleNamespace(hf_hub_download=download),
            "styletts2": SimpleNamespace(),
            "styletts2.tts": SimpleNamespace(StyleTTS2=lambda **paths: paths),
        }
        with patch.dict(sys.modules, modules):
            published = load_styletts2.__wrapped__("exact", "pinned", None)
            trained = load_styletts2.__wrapped__("exact", "pinned", "/row.pth")
        config = "/hub/Models/LibriTTS/config.yml"
        self.assertEqual(
            published,
            {"model_checkpoint_path": "/hub/Models/LibriTTS/epochs_2nd_00020.pth", "config_path": config},
        )
        self.assertEqual(trained, {"model_checkpoint_path": "/row.pth", "config_path": config})
        self.assertEqual(len(downloads), 3)
        self.assertEqual({(repo, revision) for repo, _, revision in downloads}, {("exact", "pinned")})

    def test_a_checkpoint_reaches_the_loader(self):
        with (
            patch.object(styletts2, "load_styletts2", return_value=Model()) as load,
            patch.object(styletts2, "checkpoint_file", return_value="/weights"),
        ):
            batch_styletts2({**SPEC, "checkpoint": {"id": "row"}}, self.requests(1))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/weights"))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(styletts2, "batch_styletts2", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_styletts2(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_styletts2.batch, batch_styletts2)


if __name__ == "__main__":
    unittest.main()
