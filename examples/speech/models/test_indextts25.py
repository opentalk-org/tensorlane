import os
import shutil
import sys
import tempfile
import unittest
import warnings
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import indextts25
from examples.speech.models.indextts25 import (
    _model_directory,
    batch_indextts25,
    load_indextts25,
    synthesize_indextts25,
)

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"max_mel_tokens": 800}}


class Model:
    """A take of 2 samples, then the mel-token cap."""

    def __init__(self):
        self.calls = []

    def infer(self, **settings):
        self.calls.append(settings)
        if len(self.calls) == 2:
            warnings.warn(
                "WARN: generation stopped due to exceeding `max_mel_tokens` (800).",
                RuntimeWarning,
                stacklevel=2,
            )
        return 22050, np.full((2, 1), 16384, dtype=np.int16)


class IndexTTS25Tests(unittest.TestCase):
    def requests(self, count):
        voice = Voice(reference_audio="/ref.wav", reference_text="Original.")
        return [SynthesisRequest(f"Text {i}.", "pl", voice, 43 + i, "test") for i in range(count)]

    def test_the_takes_are_the_index_tts_2_code_with_the_language(self):
        model = Model()
        spec = {**SPEC, "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.object(indextts25, "load_indextts25", return_value=model) as load,
            patch.object(indextts25, "checkpoint_file", return_value="/weights.pth"),
        ):
            first, capped = batch_indextts25(spec, self.requests(2))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/weights.pth"))
        self.assertEqual(
            (first.sample_rate, first.samples.dtype, first.samples.tolist()), (22050, np.float32, [0.5, 0.5])
        )
        self.assertIsInstance(capped, GenerationLimitError)
        call = model.calls[0]
        self.assertEqual(
            (call["text"], call["spk_audio_prompt"], call["lang"]), ("Text 0.", "/ref.wav", "pl")
        )
        self.assertEqual((call["max_mel_tokens"], call["temperature"]), (800, 0.8))

    def test_the_loader_builds_the_2_5_runtime_in_float32(self):
        runtime = SimpleNamespace(IndexTTS2=lambda **settings: settings)
        with (
            patch.dict(sys.modules, {"indextts": SimpleNamespace(), "indextts.infer_v2_5": runtime}),
            patch.object(indextts25, "_model_directory", return_value="/model") as directory,
            patch.object(torch.cuda, "is_available", return_value=False),
        ):
            model = load_indextts25.__wrapped__("exact", "pinned", "/weights.pth")
        self.assertEqual(directory.call_args.args, ("exact", "pinned", "/weights.pth"))
        self.assertEqual(
            model,
            dict(
                cfg_path="/model/config.yaml",
                model_dir="/model",
                device="cpu",
                use_cuda_kernel=False,
                use_bf16=False,
            ),
        )

    def test_the_model_directory_links_the_checkpoint_and_the_pinned_auxiliary_models(self):
        with tempfile.TemporaryDirectory() as hub:
            downloads = []

            def snapshot_download(repository, revision, allow_patterns=None):
                downloads.append((repository, revision, allow_patterns))
                path = os.path.join(hub, repository.replace("/", "--"))
                os.makedirs(path, exist_ok=True)
                for name in allow_patterns or ["config.yaml", "gpt.pth", "s2mel.pth"]:
                    Path(path, name).write_text(f"{repository}/{name}")
                return path

            with patch.dict(
                sys.modules, {"huggingface_hub": SimpleNamespace(snapshot_download=snapshot_download)}
            ):
                published = Path(_model_directory("exact", "pinned", None))
                trained = Path(_model_directory("exact", "pinned", __file__))
            self.assertEqual((published / "gpt.pth").read_text(), "exact/gpt.pth")
            self.assertEqual(os.readlink(trained / "gpt.pth"), __file__)
            self.assertEqual((trained / "s2mel.pth").read_text(), "exact/s2mel.pth")
            cache = published / "hf_cache"
            self.assertEqual(
                sorted(path.name for path in cache.iterdir()),
                ["bigvgan", "campplus_cn_common.bin", "w2v-bert-2.0"],
            )
            self.assertEqual(
                (cache / "w2v-bert-2.0" / "preprocessor_config.json").read_text(),
                "facebook/w2v-bert-2.0/preprocessor_config.json",
            )
            self.assertEqual(
                (cache / "campplus_cn_common.bin").read_text(), "funasr/campplus/campplus_cn_common.bin"
            )
            self.assertTrue((cache / "bigvgan" / "bigvgan_generator.pt").is_file())
            self.assertEqual(downloads[0], ("exact", "pinned", None))
            self.assertEqual(
                [(repository, len(revision)) for repository, revision, _ in downloads[1:4]],
                [
                    ("facebook/w2v-bert-2.0", 40),
                    ("nvidia/bigvgan_v2_22khz_80band_256x", 40),
                    ("funasr/campplus", 40),
                ],
            )
            for directory in (published, trained):
                shutil.rmtree(directory)

    def test_importing_the_runtime_leaves_the_hub_cache_where_it_was(self):
        class Redirecting:
            """The package's import: it points the Hub cache into the working directory."""

            def __getattr__(self, name):
                os.environ["HF_HUB_CACHE"] = "./checkpoints/hf_cache"
                return lambda **settings: settings

        with (
            patch.dict(os.environ, {"HF_HUB_CACHE": "/cache"}),
            patch.dict(sys.modules, {"indextts": SimpleNamespace(), "indextts.infer_v2_5": Redirecting()}),
            patch.object(indextts25, "_model_directory", return_value="/model"),
        ):
            load_indextts25.__wrapped__("exact", "pinned", None)
            self.assertEqual(os.environ["HF_HUB_CACHE"], "/cache")

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(indextts25, "batch_indextts25", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_indextts25(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_indextts25.batch, batch_indextts25)


if __name__ == "__main__":
    unittest.main()
