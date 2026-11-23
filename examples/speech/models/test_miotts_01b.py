import unittest
from dataclasses import replace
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
        return torch.full((1, len(messages[0]["content"])), 3, dtype=torch.long)

    def decode(self, tokens):
        return "".join(f"<|s_{token}|>" for token in tokens)


class Model:
    """Rows in turn: two speech tokens and the end, three that stop at the cap, the end alone."""

    device = "cpu"
    generation_config = SimpleNamespace(eos_token_id=[END, 8])

    def __init__(self):
        self.calls = []

    def generate(self, prompt, attention_mask, **settings):
        draws = torch.multinomial(torch.full((len(prompt), 1000), 0.001), num_samples=1)
        self.calls.append(
            dict(prompt=prompt.tolist(), mask=attention_mask.tolist(), draws=draws.tolist(), **settings)
        )
        generated = [[5, 6, END], [5, 6, 7], [END, END, END], [5, 6, END]][: len(prompt)]
        return torch.cat([prompt, torch.tensor(generated)], dim=1)


class Codec:
    config = SimpleNamespace(sample_rate=44100)

    def __init__(self):
        self.calls = []

    def decode(self, global_embedding, content_token_indices):
        self.calls.append((global_embedding, content_token_indices.tolist()))
        return torch.full((4,), 0.1)


def voice(codec, path):
    if path == "/broken.wav":
        raise ValueError("unreadable reference")
    return "embedding"


class MioTTSTests(unittest.TestCase):
    def requests(self, count):
        voice = Voice(reference_audio="/ref.wav", reference_text="Original.")
        return [SynthesisRequest(f" Text {'i' * i}. ", "en", voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_reference_and_failure(self):
        tokenizer, model, codec = Tokenizer(), Model(), Codec()
        requests = self.requests(4)
        requests[3] = replace(
            requests[3], voice=Voice(reference_audio="/broken.wav", reference_text="Original.")
        )
        with (
            patch.object(miotts_01b, "load_miotts_01b", return_value=(tokenizer, model, codec)) as load,
            patch.object(miotts_01b, "_voice", side_effect=voice),
        ):
            first, capped, empty, failed = batch_miotts_01b(SPEC, requests)
            batch_miotts_01b(SPEC, requests[2:3])
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (44100, np.float32, 4))
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        self.assertEqual(tokenizer.messages[0], ([{"role": "user", "content": "Text ."}], True))
        call, alone = model.calls
        self.assertEqual((call["max_new_tokens"], call["temperature"], call["do_sample"]), (3, 0.8, True))
        # Shorter prompts are padded on the left with the end token and masked.
        self.assertEqual(call["prompt"][0], [END, END, END, 3, 3, 3, 3, 3, 3])
        self.assertEqual(call["mask"][0], [0, 0, 0, 1, 1, 1, 1, 1, 1])
        self.assertEqual((call["mask"][3], call["pad_token_id"]), ([1] * 9, END))
        # A take draws the same numbers alone as in a batch, and not those of another take.
        self.assertEqual(call["draws"][2], alone["draws"][0])
        self.assertEqual(len({draw for (draw,) in call["draws"]}), 4)
        self.assertEqual(codec.calls, [("embedding", [5, 6])] * 2)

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
