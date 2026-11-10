import unittest
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import vibevoice_15b
from examples.speech.models.vibevoice_15b import batch_vibevoice_15b, synthesize_vibevoice_15b

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"cfg_scale": 1.1}}


class Processor:
    tokenizer = "tokenizer"

    def __init__(self):
        self.calls = []

    def __call__(self, **inputs):
        self.calls.append(inputs)
        return {"input_ids": torch.zeros(1, 3, dtype=torch.long), "speech_tensors": None}


class Model:
    """Takes of 2 samples, the step cap, nothing, then a failure."""

    device = torch.device("cpu")

    def __init__(self):
        self.calls, self.steps = [], None

    def set_ddpm_inference_steps(self, num_steps):
        self.steps = num_steps

    def generate(self, **inputs):
        self.calls.append(dict(draw=torch.rand(1).item(), **inputs))
        if len(self.calls) == 4:
            raise ValueError("No valid speaker lines found in script")
        audio = [torch.full((1, 2), 0.1, dtype=torch.bfloat16), torch.zeros(1, 5), None][len(self.calls) - 1]
        return SimpleNamespace(
            speech_outputs=[audio], reach_max_step_sample=torch.tensor([len(self.calls) == 2])
        )


class VibeVoice15bTests(unittest.TestCase):
    def requests(self, count, reference="/ref.wav"):
        voice = Voice(reference_audio=reference, reference_text="Original.")
        return [SynthesisRequest(f"Text {i}.\nMore.", "en", voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_reference_and_failure(self):
        processor, model = Processor(), Model()
        with patch.object(vibevoice_15b, "load_vibevoice_15b", return_value=(processor, model)) as load:
            first, capped, empty, failed = batch_vibevoice_15b(SPEC, self.requests(4))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (24000, np.float32, 2))
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        expected = []
        for seed in (43, 44, 45, 46):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call["draw"] for call in model.calls], expected)
        self.assertEqual(processor.calls[0]["text"], ["Speaker 1: Text 0. More."])
        self.assertEqual(processor.calls[0]["voice_samples"], [["/ref.wav"]])
        call = model.calls[0]
        self.assertEqual(
            (call["cfg_scale"], call["tokenizer"], call["max_new_tokens"]), (1.1, "tokenizer", None)
        )
        self.assertEqual((call["generation_config"], call["speech_tensors"]), ({"do_sample": False}, None))
        self.assertEqual(model.steps, 10)

    def test_no_reference_and_a_checkpoint(self):
        spec = {"model_id": "exact", "revision": "pinned", "checkpoint": {"project": "tts", "id": "step-1"}}
        processor, model = Processor(), Model()
        with (
            patch.object(vibevoice_15b, "checkpoint_file", return_value="/blob.safetensors") as fetch,
            patch.object(vibevoice_15b, "load_vibevoice_15b", return_value=(processor, model)) as load,
        ):
            batch_vibevoice_15b(spec, self.requests(1, reference=None))
        self.assertEqual(fetch.call_args.args, (spec,))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/blob.safetensors"))
        self.assertIsNone(processor.calls[0]["voice_samples"])
        self.assertEqual(model.calls[0]["cfg_scale"], 1.3)

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(
                vibevoice_15b, "batch_vibevoice_15b", return_value=[GenerationLimitError("cap")]
            ) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_vibevoice_15b(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_vibevoice_15b.batch, batch_vibevoice_15b)


if __name__ == "__main__":
    unittest.main()
