import unittest
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import miotts_01b
from examples.speech.models.miotts_01b import batch_miotts_01b, synthesize_miotts_01b

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"max_new_tokens": 3}}
END = 9


class Tokenizer:
    def __init__(self):
        self.messages = []

    def apply_chat_template(self, messages, add_generation_prompt, return_tensors):
        self.messages.append((messages, add_generation_prompt))
        return torch.zeros((1, 2), dtype=torch.long)

    def decode(self, tokens):
        return "".join("<|im_end|>" if token == END else f"<|s_{token}|>" for token in tokens.tolist())


class Model:
    """Two speech tokens and the end, three that stop at the cap, the end alone, then a failure."""

    device = "cpu"
    generation_config = SimpleNamespace(eos_token_id=[END, 8])

    def __init__(self):
        self.calls = []

    def generate(self, prompt, **settings):
        self.calls.append(dict(draw=torch.rand(1).item(), **settings))
        if len(self.calls) == 4:
            raise ValueError("generation failed")
        generated = [[5, 6, END], [5, 6, 7], [END]][len(self.calls) - 1]
        return torch.cat([prompt, torch.tensor([generated])], dim=1)


class Codec:
    config = SimpleNamespace(sample_rate=44100)

    def __init__(self):
        self.calls = []

    def decode(self, global_embedding, content_token_indices):
        self.calls.append((global_embedding, content_token_indices.tolist()))
        return torch.full((4,), 0.1)


class MioTTSTests(unittest.TestCase):
    def requests(self, count):
        voice = Voice(reference_audio="/ref.wav", reference_text="Original.")
        return [SynthesisRequest(f" Text {i}. ", "en", voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_reference_and_failure(self):
        tokenizer, model, codec = Tokenizer(), Model(), Codec()
        with (
            patch.object(miotts_01b, "load_miotts_01b", return_value=(tokenizer, model, codec)) as load,
            patch.object(miotts_01b, "_voice", return_value="embedding") as voice,
        ):
            first, capped, empty, failed = batch_miotts_01b(SPEC, self.requests(4))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (44100, np.float32, 4))
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        expected = []
        for seed in (43, 44, 45, 46):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call["draw"] for call in model.calls], expected)
        self.assertEqual(tokenizer.messages[0], ([{"role": "user", "content": "Text 0."}], True))
        call = model.calls[0]
        self.assertEqual((call["max_new_tokens"], call["temperature"], call["do_sample"]), (3, 0.8, True))
        self.assertEqual(voice.call_args.args, (codec, "/ref.wav"))
        self.assertEqual(codec.calls, [("embedding", [5, 6])])

    def test_a_checkpoint_reaches_the_loader(self):
        spec = {**SPEC, "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.object(miotts_01b, "load_miotts_01b", return_value=(Tokenizer(), Model(), Codec())) as load,
            patch.object(miotts_01b, "checkpoint_file", return_value="/model.safetensors"),
        ):
            batch_miotts_01b(spec, [])
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/model.safetensors"))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(miotts_01b, "batch_miotts_01b", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_miotts_01b(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_miotts_01b.batch, batch_miotts_01b)


if __name__ == "__main__":
    unittest.main()
