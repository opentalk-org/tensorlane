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

    def __call__(self, prompt, add_special_tokens):
        """One token per character of the text after the description, so prompts differ in length."""
        self.prompts.append((prompt, add_special_tokens))
        text = prompt.split("> ")[1].split("<")[0]
        return {"input_ids": [100 + len(text)] * len(text)}


class Model:
    """One draw per take, then what its text's length picks: two frames with the end token,
    two frames that stop at the cap, no frame, or a failure of the whole call."""

    device = "cpu"
    generated = {7: [*FRAMES, CODE_END], 8: FRAMES, 9: [CODE_END] * 15}

    def __init__(self):
        self.calls = []

    def generate(self, input_ids, **settings):
        draws = torch.multinomial(torch.full((len(input_ids), 50), 0.02), num_samples=1)[:, 0]
        self.calls.append(dict(input_ids=input_ids, draws=draws, **settings))
        if 110 in input_ids:
            raise ValueError("generation failed")
        rows = [self.generated[row[-1].item() - 100] for row in input_ids]
        rows = [row + [9] * (15 - len(row)) for row in rows]
        return torch.cat([input_ids, torch.tensor(rows)[:, : max(len(row) for row in rows)]], dim=1)


class Codec:
    sampling_rate = 24000

    def __init__(self):
        self.levels = []
        self.quantizer = SimpleNamespace(from_codes=lambda levels: self.levels.append(levels) or levels)

    def decoder(self, levels):
        return torch.full((1, 1, 2048 * levels[0].shape[1]), 0.1)


class Maya1Tests(unittest.TestCase):
    def requests(self, texts):
        voice = Voice(parameters={"voice": "A low voice."})
        return [SynthesisRequest(text, "en", voice, 43 + i, "test") for i, text in enumerate(texts)]

    def test_a_batch_gives_each_take_its_audio_cap_or_failure(self):
        tokenizer, model, codec = Tokenizer(), Model(), Codec()
        with patch.object(maya1, "load_maya1", return_value=(tokenizer, model, codec)) as load:
            capped, first, empty = batch_maya1(SPEC, self.requests(["Capped..", "Text 0.", "Nothing.."]))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual(
            (first.sample_rate, first.samples.dtype, len(first.samples)), (24000, np.float32, 2048)
        )
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIs(type(empty), RuntimeError)
        self.assertEqual(
            tokenizer.prompts[0],
            ('<128259><bos><description="A low voice."> Text 0.<128009><128260><128261><128257>', False),
        )
        (call,) = model.calls
        # The takes go to the model by the length of their text, padded on the left.
        self.assertEqual(
            call["input_ids"].tolist(), [[128009] * 2 + [107] * 7, [128009] + [108] * 8, [109] * 9]
        )
        self.assertEqual(call["attention_mask"].tolist(), [[0] * 2 + [1] * 7, [0] + [1] * 8, [1] * 9])
        self.assertEqual(
            (call["max_new_tokens"], call["temperature"], call["eos_token_id"]), (14, 0.4, CODE_END)
        )
        self.assertEqual(
            (call["do_sample"], call["pad_token_id"], call["cache_implementation"]), (True, 9, "static")
        )
        self.assertEqual(
            [level.tolist() for level in codec.levels[0]],
            [[[10, 20]], [[10, 10, 20, 20]], [[10] * 4 + [20] * 4]],
        )

    def test_a_take_draws_from_its_seed_alone_or_in_a_batch(self):
        model = Model()
        requests = self.requests(["Text 0.", "Text 1.", "Text 2."])
        with patch.object(maya1, "load_maya1", return_value=(Tokenizer(), model, Codec())):
            batch_maya1(SPEC, requests)
            for request in requests:
                batch_maya1(SPEC, [request])
        together, *alone = (call["draws"] for call in model.calls)
        self.assertEqual(together.tolist(), torch.cat(alone).tolist())
        self.assertNotEqual(alone[0].tolist(), alone[1].tolist())

    def test_a_batch_that_fails_runs_its_takes_one_by_one(self):
        model = Model()
        with patch.object(maya1, "load_maya1", return_value=(Tokenizer(), model, Codec())):
            first, failed = batch_maya1(SPEC, self.requests(["Text 0.", "Too long.."]))
        self.assertEqual(len(first.samples), 2048)
        self.assertIsInstance(failed, ValueError)
        self.assertEqual([len(call["input_ids"]) for call in model.calls], [2, 1, 1])

    def test_a_failure_of_the_device_is_raised(self):
        model = Model()
        model.generate = lambda input_ids, **settings: (_ for _ in ()).throw(RuntimeError("CUDA error"))
        with (
            patch.object(maya1, "load_maya1", return_value=(Tokenizer(), model, Codec())),
            self.assertRaisesRegex(RuntimeError, "CUDA error"),
        ):
            batch_maya1(SPEC, self.requests(["Text 0.", "Text 1."]))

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
            synthesize_maya1(SPEC, self.requests(["Text 0."])[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_maya1.batch, batch_maya1)


if __name__ == "__main__":
    unittest.main()
