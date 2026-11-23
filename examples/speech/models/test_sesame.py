import unittest
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import sesame
from examples.speech.models.sesame import batch_sesame, synthesize_sesame

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"max_new_tokens": 300}}


class Inputs(dict):
    def to(self, device):
        return Inputs(self, device=device)


class Processor:
    def __init__(self):
        self.conversations = []

    def apply_chat_template(self, conversation, **options):
        self.conversations.append((conversation, options))
        return Inputs(input_ids="ids")


class Model:
    """Takes that end, stop at the frame cap, hold no audio, then fail."""

    device = "cpu"
    config = SimpleNamespace(codebook_eos_token_id=0)

    def __init__(self):
        self.calls = []

    def generate(self, **arguments):
        self.calls.append(dict(arguments, draw=torch.rand(1).item()))
        if len(self.calls) == 4:
            raise ValueError("audio too long")
        frames = torch.ones(3, 4, dtype=torch.long)
        if len(self.calls) != 2:
            frames[2, :3] = 0
        samples = torch.full((0 if len(self.calls) == 3 else 5,), 0.1)
        return SimpleNamespace(sequences=frames[None], audio=[samples])


class SesameTests(unittest.TestCase):
    def requests(self, count, voice=None):
        voice = voice or Voice(reference_audio="/ref.wav", reference_text="Original.")
        return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_reference_and_failure(self):
        processor, model = Processor(), Model()
        with patch.object(sesame, "load_sesame", return_value=(processor, model)) as load:
            first, capped, empty, failed = batch_sesame(SPEC, self.requests(4))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (24000, np.float32, 5))
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        expected = []
        for seed in (43, 44, 45, 46):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call["draw"] for call in model.calls], expected)
        conversation, options = processor.conversations[0]
        self.assertEqual(
            conversation,
            [
                {
                    "role": "0",
                    "content": [
                        {"type": "text", "text": "Original."},
                        {"type": "audio", "path": "/ref.wav"},
                    ],
                },
                {"role": "0", "content": [{"type": "text", "text": "Text 0."}]},
            ],
        )
        self.assertEqual(options, {"tokenize": True, "return_dict": True})
        call = model.calls[0]
        self.assertEqual((call["input_ids"], call["device"], call["max_new_tokens"]), ("ids", "cpu", 300))
        self.assertTrue(call["output_audio"] and call["return_dict_in_generate"])

    def test_no_reference_is_one_turn_and_a_checkpoint_reaches_the_loader(self):
        processor = Processor()
        with (
            patch.object(sesame, "load_sesame", return_value=(processor, Model())) as load,
            patch.object(sesame, "checkpoint_file", return_value="/weights") as checkpoint,
        ):
            batch_sesame({**SPEC, "checkpoint": {"id": "row"}}, self.requests(1, Voice()))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/weights"))
        self.assertEqual(checkpoint.call_args.args[0]["checkpoint"], {"id": "row"})
        self.assertEqual(len(processor.conversations[0][0]), 1)

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(sesame, "batch_sesame", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_sesame(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_sesame.batch, batch_sesame)


if __name__ == "__main__":
    unittest.main()
