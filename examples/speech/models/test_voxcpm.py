import unittest
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import voxcpm
from examples.speech.models.voxcpm import batch_voxcpm, synthesize_voxcpm

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"cfg_value": 1.5}}


class Model:
    """Patches of 8 samples; "Text i." is 2 tokens, so a take stops at 22 patches. Takes of
    3 patches, the 22 of the cap, nothing, then a failure."""

    def __init__(self):
        self.calls = []
        self.tts_model = SimpleNamespace(
            text_tokenizer=lambda text: text.split(" "), patch_size=4, _decode_chunk_size=2, sample_rate=48000
        )

    def generate(self, **settings):
        self.calls.append(dict(draw=torch.rand(1).item(), **settings))
        if len(self.calls) == 4:
            raise FileNotFoundError("reference_wav_path does not exist")
        return np.zeros([24, 176, 0][len(self.calls) - 1], dtype=np.float64)


class VoxCPMTests(unittest.TestCase):
    def requests(self, count, text="Original."):
        voice = Voice(reference_audio="/ref.wav", reference_text=text)
        return [SynthesisRequest(f"Text\n {i}.", "pl", voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_reference_and_failure(self):
        model = Model()
        with patch.object(voxcpm, "load_voxcpm", return_value=model) as load:
            first, capped, empty, failed = batch_voxcpm(SPEC, self.requests(4))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual(
            (first.sample_rate, first.samples.dtype, len(first.samples)), (48000, np.float32, 24)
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
            (call["text"], call["reference_wav_path"], call["prompt_wav_path"], call["prompt_text"]),
            ("Text\n 0.", "/ref.wav", "/ref.wav", "Original."),
        )
        self.assertEqual((call["cfg_value"], call["inference_timesteps"], call["max_len"]), (1.5, 10, 4096))

    def test_max_len_caps_and_a_reference_without_text_only_clones(self):
        spec = {**SPEC, "inference": {"max_len": 3}, "checkpoint": {"project": "tts", "id": "step-1"}}
        model = Model()
        with (
            patch.object(voxcpm, "checkpoint_file", return_value="/blob.safetensors"),
            patch.object(voxcpm, "load_voxcpm", return_value=model) as load,
        ):
            (capped,) = batch_voxcpm(spec, self.requests(1, text=None))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/blob.safetensors"))
        self.assertIsInstance(capped, GenerationLimitError)
        call = model.calls[0]
        self.assertEqual(
            (call["reference_wav_path"], call["prompt_wav_path"], call["prompt_text"]),
            ("/ref.wav", None, None),
        )

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(voxcpm, "batch_voxcpm", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_voxcpm(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_voxcpm.batch, batch_voxcpm)


if __name__ == "__main__":
    unittest.main()
