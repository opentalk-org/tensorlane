import os
import sys
import tempfile
import types
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import kittentts2
from examples.speech.models.kittentts2 import batch_kittentts2, synthesize_kittentts2

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"preset": "expressive"}}


class Model:
    """Takes of 2 samples, nothing, then a failure."""

    backend = "torch"
    sample_rate = 24000

    def __init__(self):
        self.calls = []

    def generate(self, text, **settings):
        self.calls.append(dict(text=text, **settings))
        if len(self.calls) == 3:
            raise RuntimeError("the model produced no audio tokens")
        return np.full([2, 0][len(self.calls) - 1], 0.1, dtype=np.float32)


class Engine:
    """vLLM under the package's backend: a request's tokens are the length of its chunk and
    its seed as audio ids, around an id that is no audio."""

    def __init__(self):
        self.engine = self
        self.batches = []

    def prepare_request(self, chunk, seed):
        if chunk == "too long":
            raise ValueError("prompt and token budget exceed max_model_len")
        return chunk, seed

    def generate_tokens(self, chunk, seed):
        raise AssertionError("one request at a time")

    def generate(self, chunks, seeds, use_tqdm):
        self.batches.append((chunks, seeds))
        return [
            SimpleNamespace(outputs=[SimpleNamespace(token_ids=[100 + len(chunk), 5, 100 + seed])])
            for chunk, seed in zip(chunks, seeds, strict=True)
        ]


class Batched:
    """The package's model on vLLM: a text is its chunks between bars, a chunk's audio its tokens."""

    backend = "vllm"
    sample_rate = 24000
    token_map = SimpleNamespace(audio_id_base=100, audio_id_end=200)

    def __init__(self):
        self.model = Engine()

    def generate_stream(self, text, advanced, **settings):
        for chunk in text.split("|"):
            tokens = self.model.generate_tokens(chunk, advanced["seed"])
            if tokens:
                yield np.asarray(tokens, dtype=np.float32)

    def generate(self, **call):
        return np.concatenate(list(self.generate_stream(**call)))


def requests(count, language="pl", **voice):
    return [SynthesisRequest(f"Text {i}.", language, Voice(**voice), 43 + i, "test") for i in range(count)]


class KittenTTS2Tests(unittest.TestCase):
    def test_each_take_has_its_seed_reference_and_failure(self):
        model = Model()
        cloned = requests(3, reference_audio="/ref.wav", reference_text="Original.")
        with patch.object(kittentts2, "load_kittentts2", return_value=model) as load:
            first, empty, failed = batch_kittentts2(SPEC, cloned)
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (24000, np.float32, 2))
        self.assertIs(type(empty), RuntimeError)
        self.assertIn("no audio tokens", str(failed))
        self.assertEqual(
            [call["advanced"] for call in model.calls], [{"seed": seed} for seed in (43, 44, 45)]
        )
        self.assertEqual(
            model.calls[0],
            dict(
                text="Text 0.",
                reference="/ref.wav",
                reference_text="Original.",
                normalize=False,
                advanced={"seed": 43},
                preset="expressive",
                max_new_tokens=1000,
            ),
        )

    def test_vllm_gets_the_chunks_of_all_takes_together_each_with_its_takes_seed(self):
        model = Batched()
        voice = Voice(reference_audio="/ref.wav", reference_text="Original.")
        texts = ("a|bb", "ccc|too long", "dddd")
        takes = [SynthesisRequest(text, "en", voice, 43 + i, "test") for i, text in enumerate(texts)]
        with patch.object(kittentts2, "load_kittentts2", return_value=model):
            first, failed, last = batch_kittentts2(SPEC, takes)
        self.assertEqual(model.model.batches, [(["a", "bb", "dddd"], [43, 43, 45])])
        self.assertEqual((first.samples.tolist(), last.samples.tolist()), ([1, 43, 2, 43], [4, 45]))
        self.assertIn("max_model_len", str(failed))
        self.assertNotIn("generate_tokens", vars(model.model))

    def test_a_voice_without_a_recording_is_a_built_in_voice_of_its_language(self):
        model = Model()
        with patch.object(kittentts2, "load_kittentts2", return_value=model):
            batch_kittentts2(
                {"model_id": "exact", "revision": "pinned"},
                requests(1) + requests(1, "en") + requests(1, "en", parameters={"voice": "Kiki"}),
            )
        self.assertEqual([call.get("voice") for call in model.calls], ["PolishNewsAnchor", "Bruno", "Kiki"])
        self.assertEqual([call["normalize"] for call in model.calls], [False, True, True])
        self.assertEqual(model.calls[0]["preset"], "stable")
        self.assertNotIn("reference", model.calls[0])

    def test_checkpoint_row_reaches_the_loader(self):
        spec = {**SPEC, "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.object(kittentts2, "checkpoint_file", return_value="/step-1.safetensors") as fetch,
            patch.object(kittentts2, "load_kittentts2", return_value=Model()) as load,
        ):
            batch_kittentts2(spec, requests(1))
        self.assertEqual(fetch.call_args.args, (spec,))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/step-1.safetensors"))

    def load(self, published, checkpoint, cuda):
        """What `KittenTTS` is called with, under fakes of the libraries the loader imports."""
        calls = []
        modules = {
            "torch": types.SimpleNamespace(cuda=types.SimpleNamespace(is_available=lambda: cuda)),
            "huggingface_hub": types.SimpleNamespace(
                snapshot_download=lambda *args, **options: str(published)
            ),
            "kittenml": types.SimpleNamespace(
                KittenTTS=lambda path, **options: calls.append((path, options))
            ),
        }
        with patch.dict(sys.modules, modules), patch.dict(os.environ):
            kittentts2.load_kittentts2.__wrapped__("exact", "pinned", checkpoint)
            engine_in_process = os.environ.get("VLLM_ENABLE_V1_MULTIPROCESSING")
        return *calls[0], engine_in_process

    def test_the_language_model_runs_in_vllm_on_cuda_only(self):
        path, options, in_process = self.load("/published", None, cuda=True)
        self.assertEqual((path, in_process), ("/published", "0"))
        self.assertEqual(options, dict(device="cuda", backend="vllm", vllm_options=kittentts2.VLLM))
        self.assertIsNone(kittentts2.VLLM["quantization"])
        self.assertEqual(self.load("/published", None, cuda=False)[1:], (dict(device="cpu"), None))

    def test_a_checkpoint_replaces_the_weights_file_of_the_published_directory(self):
        with tempfile.TemporaryDirectory() as root:
            published = Path(root, "published")
            (published / "lm").mkdir(parents=True)
            for name in ("config.json", "lm/tokenizer.json", kittentts2.WEIGHTS):
                (published / name).write_text(f"published {name}")
            checkpoint = Path(root, "step-1.safetensors")
            checkpoint.write_text("trained")
            path = Path(self.load(published, str(checkpoint), cuda=True)[0])
            self.assertNotEqual(path, published)
            self.assertEqual((path / kittentts2.WEIGHTS).read_text(), "trained")
            self.assertEqual((path / "lm/tokenizer.json").read_text(), "published lm/tokenizer.json")
            self.assertEqual((path / "config.json").read_text(), "published config.json")
            self.assertEqual((published / kittentts2.WEIGHTS).read_text(), f"published {kittentts2.WEIGHTS}")

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(kittentts2, "batch_kittentts2", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_kittentts2(SPEC, requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_kittentts2.batch, batch_kittentts2)


if __name__ == "__main__":
    unittest.main()
