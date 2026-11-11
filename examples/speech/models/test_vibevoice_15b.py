import unittest
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import vibevoice_15b
from examples.speech.models.vibevoice_15b import batch_vibevoice_15b, synthesize_vibevoice_15b

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"cfg_scale": 1.1}}
SPEECH, END = 5, 6


class Processor:
    """A text that starts with a digit has that many frames of speech; "broken" fails its call."""

    tokenizer = SimpleNamespace(speech_diffusion_id=SPEECH)

    audio_processor = SimpleNamespace(sampling_rate=24000)

    def __init__(self):
        self.calls = []

    def __call__(self, **inputs):
        self.calls.append(inputs)
        if any("broken" in text for text in inputs["text"]):
            raise ValueError("No valid speaker lines found in script")
        frames = [int(text.removeprefix("Speaker 1: ")[0]) for text in inputs["text"]]
        return {"input_ids": torch.tensor(frames)[:, None], "speech_tensors": None}


class Head:
    device = torch.device("cpu")

    def __call__(self, combined, step, condition):
        return torch.zeros_like(combined)


class Model:
    """Two samples a frame; a take of 9 frames stops at the step cap. The scheduler leaves the
    noise as it is, so a frame's latent is the noise its row drew."""

    device = torch.device("cpu")
    config = SimpleNamespace(acoustic_vae_dim=3)

    def __init__(self):
        self.calls, self.steps, self.ddpm_inference_steps = [], [], None
        self.embedding = torch.nn.Embedding(16, 2)
        scheduler = SimpleNamespace(
            timesteps=torch.tensor([2.0, 1.0]),
            set_timesteps=self.steps.append,
            step=lambda eps, step, speech: SimpleNamespace(prev_sample=speech),
        )
        self.model = SimpleNamespace(noise_scheduler=scheduler, prediction_head=Head())

    def set_ddpm_inference_steps(self, num_steps):
        self.ddpm_inference_steps = num_steps

    def get_input_embeddings(self):
        return self.embedding

    def generate(self, input_ids, cfg_scale, **inputs):
        frames = input_ids[:, 0]
        latents = [[] for _ in frames]
        self.calls.append(dict(cfg_scale=cfg_scale, latents=latents, **inputs))
        self.embedding(input_ids)
        for step in range(int(frames.max())):
            self.embedding(torch.where(frames > step, SPEECH, END))
            rows = (frames > step).nonzero().flatten().tolist()
            condition = torch.zeros(len(rows), 2)
            drawn = self.sample_speech_tokens(condition, condition, cfg_scale=cfg_scale)
            for row, latent in zip(rows, drawn, strict=True):
                latents[row].append(latent.tolist())
        return SimpleNamespace(
            speech_outputs=[
                torch.full((1, 2 * int(count)), 0.1, dtype=torch.bfloat16) if count else None
                for count in frames
            ],
            reach_max_step_sample=frames == 9,
        )


def request(text, seed, reference="/ref.wav"):
    return SynthesisRequest(
        text, "en", Voice(reference_audio=reference, reference_text="Original."), seed, "test"
    )


class VibeVoice15bTests(unittest.TestCase):
    def setUp(self):
        self.processor, self.model = Processor(), Model()
        patcher = patch.object(vibevoice_15b, "load_vibevoice_15b", return_value=(self.processor, self.model))
        self.load = patcher.start()
        self.addCleanup(patcher.stop)
        reader = patch.object(vibevoice_15b, "_reference", side_effect=lambda path, rate: (path, rate))
        reader.start()
        self.addCleanup(reader.stop)

    def test_takes_decode_together_each_with_its_reference_and_cap(self):
        requests = [
            request("3 frames,\nthe longer text.", 43),
            request("9 at the cap.", 44, "/other.wav"),
            request("0 says nothing.", 45),
            request("1 frame.", 46),
        ]
        long, capped, empty, short = batch_vibevoice_15b(SPEC, requests)
        self.assertEqual(self.load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((long.sample_rate, long.samples.dtype, len(long.samples)), (24000, np.float32, 6))
        self.assertEqual(len(short.samples), 2)
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIs(type(empty), RuntimeError)
        (inputs,) = self.processor.calls
        # Shortest text first.
        self.assertEqual(
            inputs["text"],
            [
                "Speaker 1: 1 frame.",
                "Speaker 1: 9 at the cap.",
                "Speaker 1: 0 says nothing.",
                "Speaker 1: 3 frames, the longer text.",
            ],
        )
        # Each reference is read by the adapter at the processor's rate, not handed over as a path.
        self.assertEqual(
            inputs["voice_samples"],
            [[("/ref.wav", 24000)], [("/other.wav", 24000)], [("/ref.wav", 24000)], [("/ref.wav", 24000)]],
        )
        (call,) = self.model.calls
        self.assertEqual(
            (call["cfg_scale"], call["tokenizer"], call["max_new_tokens"]),
            (1.1, self.processor.tokenizer, None),
        )
        self.assertEqual((call["generation_config"], call["speech_tensors"]), ({"do_sample": False}, None))
        self.assertEqual((self.model.ddpm_inference_steps, set(self.model.steps)), (10, {10}))
        self.assertNotIn("sample_speech_tokens", vars(self.model))

    def test_a_take_draws_its_noise_from_its_seed_in_any_batch(self):
        batch_vibevoice_15b(SPEC, [request("4 frames.", 7)])
        batch_vibevoice_15b(
            SPEC, [request("4 frames.", 7), request("2 frames", 8), request("3 frames, more.", 7)]
        )
        (alone,), (other, together, same) = (call["latents"] for call in self.model.calls)
        generator = torch.Generator().manual_seed(7)
        expected = [torch.randn(3, generator=generator).tolist() for _ in range(4)]
        self.assertEqual(alone, expected)
        self.assertEqual(together, expected)
        self.assertEqual(same, expected[:3])
        self.assertNotEqual(other, expected[:2])

    def test_takes_decode_in_groups_with_and_without_a_reference(self):
        requests = [request(f"1 frame{'.' * n}", n) for n in range(9)]
        requests += [request("1 frame, no voice.", 9, reference=None)]
        outputs = batch_vibevoice_15b({"model_id": "exact", "revision": "pinned"}, requests)
        self.assertEqual([len(audio.samples) for audio in outputs], [2] * 10)
        self.assertEqual([len(call["text"]) for call in self.processor.calls], [8, 1, 1])
        self.assertIsNone(self.processor.calls[2]["voice_samples"])
        self.assertEqual(self.model.calls[0]["cfg_scale"], 1.3)

    def test_a_failed_batch_runs_its_takes_one_by_one(self):
        first, broken = batch_vibevoice_15b(SPEC, [request("1 frame.", 1), request("1 broken.", 2)])
        self.assertEqual(len(first.samples), 2)
        self.assertIsInstance(broken, ValueError)
        self.assertEqual(len(self.processor.calls), 3)

    def test_a_device_failure_is_raised(self):
        with (
            patch.object(self.model, "generate", side_effect=RuntimeError("CUDA error: out of memory")),
            self.assertRaisesRegex(RuntimeError, "CUDA error"),
        ):
            batch_vibevoice_15b(SPEC, [request("1 frame.", 1), request("1 frame", 2)])

    def test_a_checkpoint_reaches_the_loader(self):
        spec = {"model_id": "exact", "revision": "pinned", "checkpoint": {"project": "tts", "id": "step-1"}}
        with patch.object(vibevoice_15b, "checkpoint_file", return_value="/blob.safetensors") as fetch:
            batch_vibevoice_15b(spec, [])
        self.assertEqual(fetch.call_args.args, (spec,))
        self.assertEqual(self.load.call_args.args, ("exact", "pinned", "/blob.safetensors"))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(
                vibevoice_15b, "batch_vibevoice_15b", return_value=[GenerationLimitError("cap")]
            ) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_vibevoice_15b(SPEC, request("1 frame.", 1))
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_vibevoice_15b.batch, batch_vibevoice_15b)


if __name__ == "__main__":
    unittest.main()
