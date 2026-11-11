import unittest
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import longcat_1b
from examples.speech.models.longcat_1b import batch_longcat_1b, synthesize_longcat_1b

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"steps": 8}}
VOICE = Voice(reference_audio="/ref.wav", reference_text="Original.")


class UTILS:
    normalize_text = staticmethod(str.lower)

    @staticmethod
    def approx_duration_from_text(text, max_duration):
        return min(max_duration, 0.25 * len(text))

    @staticmethod
    def load_audio(path, rate):
        return torch.full((1, 8), float(rate))


class Model:
    """Frames of 100 samples, at most 3 s of them; takes of 2 samples, nothing, then a failure."""

    config = SimpleNamespace(sampling_rate=1000, latent_hop=100, max_wav_duration=3)

    def __init__(self):
        self.calls = []
        self.encoded = 0

    def encode_prompt_audio(self, prompt):
        self.encoded += 1
        return None, 5

    def __call__(self, **inputs):
        self.calls.append(dict(draw=torch.rand(1).item(), **inputs))
        if len(self.calls) == 3:
            raise ValueError("generation failed")
        return SimpleNamespace(waveform=torch.full((1, [2, 0][len(self.calls) - 1]), 0.1))


def tokenizer(texts, padding, return_tensors):
    return SimpleNamespace(input_ids=texts, attention_mask=(padding, return_tensors))


class LongCatTests(unittest.TestCase):
    def requests(self, texts, voice=VOICE):
        return [SynthesisRequest(text, "en", voice, 43 + i, "test") for i, text in enumerate(texts)]

    def test_each_take_has_its_seed_reference_length_and_failure(self):
        model = Model()
        requests = self.requests(["Text 0.", "A longer text.", "Text 2.", "Text 3."])
        with patch.object(longcat_1b, "load_longcat_1b", return_value=(model, tokenizer, UTILS)) as load:
            first, capped, empty, failed = batch_longcat_1b(SPEC, requests)
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (1000, np.float32, 2))
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        expected = []
        for seed in (43, 45, 46):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call["draw"] for call in model.calls], expected)
        # The takes share one reference: it is loaded and measured once.
        self.assertEqual(model.encoded, 1)
        call = model.calls[0]
        self.assertEqual(call["input_ids"], ["original. text 0."])
        self.assertEqual(call["attention_mask"], ("longest", "pt"))
        self.assertEqual(call["prompt_audio"].tolist(), [[[1000.0] * 8]])
        self.assertEqual((call["duration"], call["steps"], call["cfg_strength"]), (17 + 5, 8, 4.0))

    def test_a_short_reference_transcript_stretches_the_take(self):
        model = Model()
        voice = Voice(reference_audio="/ref.wav", reference_text="H")
        with patch.object(longcat_1b, "load_longcat_1b", return_value=(model, tokenizer, UTILS)):
            batch_longcat_1b(SPEC, self.requests(["Text."], voice))
        self.assertEqual(model.calls[0]["duration"], int(1.25 * 1.5 * 10) + 5)

    def test_no_reference_and_a_checkpoint_reaches_the_loader(self):
        model = Model()
        spec = {**SPEC, "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.object(longcat_1b, "load_longcat_1b", return_value=(model, tokenizer, UTILS)) as load,
            patch.object(longcat_1b, "checkpoint_file", return_value="/model.safetensors"),
        ):
            batch_longcat_1b(spec, self.requests(["Text 0."], Voice()))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/model.safetensors"))
        call = model.calls[0]
        self.assertEqual((call["input_ids"], call["prompt_audio"], call["duration"]), (["text 0."], None, 17))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(longcat_1b, "batch_longcat_1b", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_longcat_1b(SPEC, self.requests(["Text."])[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_longcat_1b.batch, batch_longcat_1b)


if __name__ == "__main__":
    unittest.main()
