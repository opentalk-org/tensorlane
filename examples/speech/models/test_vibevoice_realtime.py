import unittest
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import vibevoice_realtime
from examples.speech.models.vibevoice_realtime import batch_vibevoice_realtime, synthesize_vibevoice_realtime

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"ddpm_steps": 8}}


class Processor:
    tokenizer = "tokenizer"

    def __init__(self):
        self.calls = []

    def process_input_with_cached_prompt(self, **inputs):
        self.calls.append(inputs)
        return {"tts_text_ids": torch.zeros(1, 3, dtype=torch.long), "speech_tensors": None}


class Model:
    """Takes of 2 samples, the length cap, nothing, then a failure."""

    device = torch.device("cpu")

    def __init__(self):
        self.calls, self.steps = [], None

    def set_ddpm_inference_steps(self, num_steps):
        self.steps = num_steps

    def generate(self, **inputs):
        self.calls.append(dict(draw=torch.rand(1).item(), **inputs))
        inputs["all_prefilled_outputs"]["lm"] = "consumed"
        if len(self.calls) == 4:
            raise AssertionError("Currently only supports batch size == 1")
        audio = [torch.full((1, 2), 0.1, dtype=torch.bfloat16), torch.zeros(1, 5), None][len(self.calls) - 1]
        return SimpleNamespace(
            speech_outputs=[audio], reach_max_step_sample=torch.tensor([len(self.calls) == 2])
        )


class VibeVoiceRealtimeTests(unittest.TestCase):
    def requests(self, count, **parameters):
        voice = Voice(parameters=parameters)
        return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]

    def run_batch(self, spec, requests, checkpoint=None):
        processor, model = Processor(), Model()
        preset = {"lm": "cache"}
        with (
            patch.object(vibevoice_realtime, "checkpoint_file", return_value=checkpoint),
            patch.object(
                vibevoice_realtime, "load_vibevoice_realtime", return_value=(processor, model)
            ) as load,
            patch.object(vibevoice_realtime, "_voice", return_value=preset) as voice,
        ):
            outputs = batch_vibevoice_realtime(spec, requests)
        self.assertEqual(preset, {"lm": "cache"})
        return outputs, processor, model, load, voice

    def test_each_take_has_its_seed_voice_and_failure(self):
        (first, capped, empty, failed), processor, model, load, voice = self.run_batch(SPEC, self.requests(4))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (24000, np.float32, 2))
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, AssertionError)
        expected = []
        for seed in (43, 44, 45, 46):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call["draw"] for call in model.calls], expected)
        self.assertEqual(voice.call_args.args, ("en-Emma_woman", "cpu"))
        self.assertEqual(
            (processor.calls[0]["text"], processor.calls[0]["cached_prompt"]), ("Text 0.", {"lm": "cache"})
        )
        call = model.calls[0]
        self.assertEqual(
            (call["cfg_scale"], call["tokenizer"], call["max_new_tokens"]), (1.5, "tokenizer", None)
        )
        self.assertEqual(call["generation_config"], {"do_sample": False})
        self.assertEqual(model.steps, 8)

    def test_a_named_voice_and_a_checkpoint(self):
        spec = {"model_id": "exact", "revision": "pinned", "checkpoint": {"project": "tts", "id": "step-1"}}
        _, _, model, load, voice = self.run_batch(
            spec, self.requests(1, voice="en-Mike_man"), "/blob.safetensors"
        )
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/blob.safetensors"))
        self.assertEqual(voice.call_args.args, ("en-Mike_man", "cpu"))
        self.assertEqual(model.steps, 5)

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(
                vibevoice_realtime, "batch_vibevoice_realtime", return_value=[GenerationLimitError("cap")]
            ) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_vibevoice_realtime(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_vibevoice_realtime.batch, batch_vibevoice_realtime)


if __name__ == "__main__":
    unittest.main()
