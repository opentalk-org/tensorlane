import os
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import miratts
from examples.speech.models.miratts import batch_miratts, synthesize_miratts

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"temperature": 0.6}}


class Model:
    """A reference that cannot be read, then takes of 2 samples, at the cap, of nothing and one that fails."""

    def __init__(self):
        self.encoded, self.batches = [], []
        self.codec = SimpleNamespace(
            format_prompt=lambda text, context, extra: f"{text}|{context}", decode=self.decode
        )

    def encode_audio(self, path):
        self.encoded.append(path)
        if path == "/missing.wav":
            raise FileNotFoundError(path)
        return f"context of {path}"

    def pipe(self, prompts, gen_config, do_preprocess):
        self.batches.append((prompts, gen_config, do_preprocess))
        reasons = ["stop", "length", "stop", "stop"]
        return [SimpleNamespace(text=f"tokens {i}", finish_reason=reasons[i]) for i in range(len(prompts))]

    def decode(self, tokens, context):
        if tokens == "tokens 3":
            raise ValueError("no speech tokens")
        return torch.full((1, 0 if tokens == "tokens 2" else 2), 0.1, dtype=torch.float16)


class MiraTTSTests(unittest.TestCase):
    def requests(self, references):
        return [
            SynthesisRequest(f"Text {i}.", "en", Voice(reference_audio=reference), 43 + i, "test")
            for i, reference in enumerate(references)
        ]

    def test_one_batch_with_each_take_its_seed_reference_cut_and_failure(self):
        model = Model()
        requests = self.requests(["/missing.wav", "/a.wav", "/a.wav", "/b.wav", "/a.wav"])
        with patch.object(miratts, "load_miratts", return_value=(model, dict)) as load:
            missing, first, capped, empty, failed = batch_miratts(SPEC, requests)
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertIsInstance(missing, FileNotFoundError)
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (48000, np.float32, 2))
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        self.assertEqual(model.encoded, ["/missing.wav", "/a.wav", "/b.wav"])
        ((prompts, configs, do_preprocess),) = model.batches
        self.assertEqual(prompts[0], "Text 1.|context of /a.wav")
        self.assertEqual(prompts[2], "Text 3.|context of /b.wav")
        self.assertEqual([config["random_seed"] for config in configs], [44, 45, 46, 47])
        self.assertEqual((configs[0]["temperature"], configs[0]["max_new_tokens"]), (0.6, 1024))
        self.assertEqual((configs[0]["do_sample"], do_preprocess), (True, False))

    def test_a_checkpoint_reaches_the_loader_and_replaces_the_weights_file(self):
        spec = {**SPEC, "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.object(miratts, "load_miratts", return_value=(Model(), dict)) as load,
            patch.object(miratts, "checkpoint_file", return_value="/step.safetensors"),
        ):
            batch_miratts(spec, [])
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/step.safetensors"))
        with tempfile.TemporaryDirectory() as published:
            for name in ("config.json", "model.safetensors"):
                open(os.path.join(published, name), "w").close()
            directory = miratts._with_weights(published, "/step.safetensors")
            self.assertEqual(os.readlink(os.path.join(directory, "model.safetensors")), "/step.safetensors")
            self.assertEqual(
                os.readlink(os.path.join(directory, "config.json")), os.path.join(published, "config.json")
            )

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(miratts, "batch_miratts", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_miratts(SPEC, self.requests(["/a.wav"])[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_miratts.batch, batch_miratts)


if __name__ == "__main__":
    unittest.main()
