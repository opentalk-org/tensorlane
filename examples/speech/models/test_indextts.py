import os
import sys
import unittest
import warnings
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import indextts
from examples.speech.models.indextts import batch_indextts, index_model, synthesize_indextts

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"temperature": 0.6}}


class Model:
    """Takes of 2 samples, the mel-token cap, nothing, then a failure."""

    def __init__(self):
        self.calls = []

    def infer(self, **settings):
        self.calls.append(dict(draw=torch.rand(1).item(), **settings))
        if len(self.calls) == 2:
            warnings.warn(
                "WARN: generation stopped due to exceeding `max_mel_tokens` (1500).",
                RuntimeWarning,
                stacklevel=2,
            )
        if len(self.calls) == 4:
            raise FileNotFoundError("/ref.wav")
        return 22050, np.full(([2, 2, 0][len(self.calls) - 1], 1), 16384, dtype=np.int16)


class Config(dict):
    __getattr__, __setattr__ = dict.__getitem__, dict.__setitem__


class IndexTTSTests(unittest.TestCase):
    def requests(self, count):
        voice = Voice(reference_audio="/ref.wav", reference_text="Original.")
        return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_reference_and_failure(self):
        model = Model()
        with patch.object(indextts, "load_indextts", return_value=model) as load:
            first, capped, empty, failed = batch_indextts(SPEC, self.requests(4))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual(
            (first.sample_rate, first.samples.dtype, first.samples.tolist()), (22050, np.float32, [0.5, 0.5])
        )
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, FileNotFoundError)
        expected = []
        for seed in (43, 44, 45, 46):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call["draw"] for call in model.calls], expected)
        call = model.calls[0]
        self.assertEqual(
            (call["text"], call["spk_audio_prompt"], call["output_path"]), ("Text 0.", "/ref.wav", None)
        )
        self.assertEqual((call["temperature"], call["top_k"], call["max_mel_tokens"]), (0.6, 30, 1500))
        self.assertNotIn("lang", call)

    def test_a_checkpoint_replaces_the_gpt_weights_of_the_pinned_revision(self):
        saved = {}
        conf = SimpleNamespace(
            OmegaConf=SimpleNamespace(
                load=lambda path: Config(gpt_checkpoint="gpt.pth", source=path),
                save=lambda settings, path: saved.update(settings, path=path),
            )
        )
        hub = SimpleNamespace(snapshot_download=lambda model_id, revision: f"/hub/{model_id}/{revision}")
        runtime = lambda **settings: settings  # noqa: E731
        with patch.dict(sys.modules, {"omegaconf": conf, "huggingface_hub": hub}):
            published = index_model(runtime, "exact", "pinned", None, use_fp16=True)
            trained = index_model(runtime, "exact", "pinned", "/weights.pth", use_fp16=True)
        device = "cuda" if torch.cuda.is_available() else "cpu"
        self.assertEqual(
            published,
            dict(
                cfg_path="/hub/exact/pinned/config.yaml",
                model_dir="/hub/exact/pinned",
                device=device,
                use_cuda_kernel=False,
                use_fp16=True,
            ),
        )
        self.assertEqual((trained["cfg_path"], trained["model_dir"]), (saved["path"], "/hub/exact/pinned"))
        self.assertEqual(
            (saved["gpt_checkpoint"], saved["source"]), ("/weights.pth", "/hub/exact/pinned/config.yaml")
        )

    def test_the_checkpoint_reaches_the_loader(self):
        spec = {**SPEC, "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.object(indextts, "load_indextts", return_value=Model()) as load,
            patch.object(indextts, "checkpoint_file", return_value="/weights.pth") as fetch,
        ):
            batch_indextts(spec, self.requests(1))
        self.assertEqual(fetch.call_args.args, (spec,))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/weights.pth"))

    def test_the_package_cannot_move_the_hub_cache(self):
        with patch.dict(os.environ, {"HF_HUB_CACHE": "/cache"}):
            with indextts.hub_cache_kept():
                os.environ["HF_HUB_CACHE"] = "./checkpoints/hf_cache"
            self.assertEqual(os.environ["HF_HUB_CACHE"], "/cache")
            del os.environ["HF_HUB_CACHE"]
            with indextts.hub_cache_kept():
                os.environ["HF_HUB_CACHE"] = "./checkpoints/hf_cache"
            self.assertNotIn("HF_HUB_CACHE", os.environ)

    def test_the_hub_client_reads_its_cache_before_the_package_loads(self):
        hub = {
            name: sys.modules.pop(name) for name in list(sys.modules) if name.startswith("huggingface_hub")
        }
        self.addCleanup(sys.modules.update, hub)
        with indextts.hub_cache_kept():
            self.assertIn("huggingface_hub.constants", sys.modules)

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(indextts, "batch_indextts", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_indextts(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_indextts.batch, batch_indextts)


if __name__ == "__main__":
    unittest.main()
