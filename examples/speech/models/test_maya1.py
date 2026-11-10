import unittest
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import maya1
from examples.speech.models.maya1 import CODE_END, CODE_MIN, batch_maya1, synthesize_maya1

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"max_new_tokens": 14}}
FRAMES = [CODE_MIN + slot * 4096 + code for code in (10, 20) for slot in range(7)]


class Tokenizer:
    bos_token, pad_token_id = "<bos>", 9

    def __init__(self):
        self.prompts = []

    def decode(self, tokens):
        return "".join(f"<{token}>" for token in tokens)

    def __call__(self, prompt, return_tensors, add_special_tokens):
        self.prompts.append((prompt, add_special_tokens))
        return SimpleNamespace(to=lambda device: {"input_ids": torch.zeros((1, 3), dtype=torch.long)})


class Model:
    """Two frames with the end token, two frames that stop at the cap, no frame, then a failure."""

    device = "cpu"

    def __init__(self):
        self.calls = []

    def generate(self, input_ids, **settings):
        self.calls.append(dict(draw=torch.rand(1).item(), **settings))
        if len(self.calls) == 4:
            raise ValueError("generation failed")
        generated = [[*FRAMES, CODE_END], FRAMES, [CODE_END]][len(self.calls) - 1]
        return torch.cat([input_ids, torch.tensor([generated])], dim=1)


class Codec:
    sampling_rate = 24000

    def __init__(self):
        self.levels = []
        self.quantizer = SimpleNamespace(from_codes=lambda levels: self.levels.append(levels) or levels)

    def decoder(self, levels):
        return torch.full((1, 1, 2048 * levels[0].shape[1]), 0.1)


class Maya1Tests(unittest.TestCase):
    def requests(self, count):
        voice = Voice(parameters={"description": "A low voice."})
        return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_description_and_failure(self):
        tokenizer, model, codec = Tokenizer(), Model(), Codec()
        with patch.object(maya1, "load_maya1", return_value=(tokenizer, model, codec)) as load:
            first, capped, empty, failed = batch_maya1(SPEC, self.requests(4))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual(
            (first.sample_rate, first.samples.dtype, len(first.samples)), (24000, np.float32, 2048)
        )
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        expected = []
        for seed in (43, 44, 45, 46):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call["draw"] for call in model.calls], expected)
        self.assertEqual(
            tokenizer.prompts[0],
            ('<128259><bos><description="A low voice."> Text 0.<128009><128260><128261><128257>', False),
        )
        call = model.calls[0]
        self.assertEqual(
            (call["max_new_tokens"], call["temperature"], call["eos_token_id"]), (14, 0.4, CODE_END)
        )
        self.assertEqual((call["do_sample"], call["pad_token_id"]), (True, 9))
        self.assertEqual(
            [level.tolist() for level in codec.levels[0]],
            [[[10, 20]], [[10, 10, 20, 20]], [[10] * 4 + [20] * 4]],
        )

    def test_frames_of_seven_tokens_become_three_levels(self):
        tokens = [1, *(CODE_MIN + slot * 4096 + slot for slot in range(7)), CODE_MIN, CODE_END, CODE_MIN]
        self.assertEqual(
            [level.tolist() for level in maya1._levels(tokens, "cpu")], [[[0]], [[1, 4]], [[2, 3, 5, 6]]]
        )

    def test_a_checkpoint_reaches_the_loader(self):
        spec = {**SPEC, "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.object(maya1, "load_maya1", return_value=(Tokenizer(), Model(), Codec())) as load,
            patch.object(maya1, "checkpoint_file", return_value="/model.safetensors"),
        ):
            batch_maya1(spec, [])
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/model.safetensors"))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(maya1, "batch_maya1", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_maya1(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_maya1.batch, batch_maya1)


if __name__ == "__main__":
    unittest.main()
