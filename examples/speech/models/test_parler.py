import types
import unittest
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import parler
from examples.speech.models.parler import DESCRIPTION, batch_parler, synthesize_parler

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"temperature": 0.8, "max_length": 110}}


def tokenizer(texts, return_tensors, padding):
    ids = torch.tensor([[len(text)] for text in texts])
    return types.SimpleNamespace(input_ids=ids, attention_mask=torch.ones_like(ids))


class Model:
    """One draw per codebook row, then per take a padded audio whose length its text's length
    picks: 2 samples, the 101-frame cap, no valid frame, or a failure of the whole call."""

    device = "cpu"
    config = types.SimpleNamespace(sampling_rate=44100)
    decoder = types.SimpleNamespace(num_codebooks=9)
    lengths = {7: 2, 8: 100 * 512, 9: 1}

    def __init__(self):
        self.calls = []

    def generate(self, **settings):
        rows = len(settings["prompt_input_ids"])
        draws = torch.multinomial(torch.full((rows * 9, 50), 0.02), num_samples=1).reshape(rows, 9)
        self.calls.append(dict(draws=draws, **settings))
        if 10 in settings["prompt_input_ids"]:
            raise ValueError("Input length exceeds max_length")
        lengths = [self.lengths[length.item()] for length in settings["prompt_input_ids"]]
        return types.SimpleNamespace(sequences=torch.full((rows, 100 * 512 + 3), 0.1), audios_length=lengths)


class ParlerTests(unittest.TestCase):
    def requests(self, texts, **parameters):
        voice = Voice(parameters=parameters)
        return [SynthesisRequest(text, "en", voice, 43 + i, "test") for i, text in enumerate(texts)]

    def test_a_batch_gives_each_take_its_audio_cap_or_failure(self):
        model = Model()
        requests = self.requests(["Capped..", "Text 0.", "Nothing.."], voice="A calm voice.")
        with patch.object(parler, "load_parler", return_value=(model, tokenizer)) as load:
            capped, first, empty = batch_parler(SPEC, requests)
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (44100, np.float32, 2))
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIs(type(empty), RuntimeError)
        (call,) = model.calls
        # The takes go to the model by the length of their text.
        self.assertEqual(call["prompt_input_ids"].tolist(), [[7], [8], [9]])
        self.assertEqual(call["input_ids"].tolist(), [[len("A calm voice.")]] * 3)
        self.assertEqual(
            (call["attention_mask"].shape, call["prompt_attention_mask"].shape), ((3, 1), (3, 1))
        )
        self.assertEqual(
            (call["temperature"], call["do_sample"], call["max_length"], call["return_dict_in_generate"]),
            (0.8, True, 110, True),
        )

    def test_a_take_draws_from_its_seed_alone_or_in_a_batch(self):
        model = Model()
        requests = self.requests(["Text 0.", "Text 1.", "Text 2."])
        with patch.object(parler, "load_parler", return_value=(model, tokenizer)):
            batch_parler(SPEC, requests)
            for request in requests:
                batch_parler(SPEC, [request])
        together, *alone = (call["draws"] for call in model.calls)
        self.assertEqual(together.tolist(), torch.cat(alone).tolist())
        self.assertNotEqual(alone[0].tolist(), alone[1].tolist())

    def test_a_batch_that_fails_runs_its_takes_one_by_one(self):
        model = Model()
        with patch.object(parler, "load_parler", return_value=(model, tokenizer)):
            first, failed = batch_parler(SPEC, self.requests(["Text 0.", "Too long.."]))
        self.assertEqual(len(first.samples), 2)
        self.assertIsInstance(failed, ValueError)
        self.assertEqual([len(call["prompt_input_ids"]) for call in model.calls], [2, 1, 1])

    def test_a_failure_of_the_device_is_raised(self):
        model = Model()
        model.generate = lambda **settings: (_ for _ in ()).throw(
            RuntimeError("CUDA error: device-side assert")
        )
        with (
            patch.object(parler, "load_parler", return_value=(model, tokenizer)),
            self.assertRaisesRegex(RuntimeError, "CUDA error"),
        ):
            batch_parler(SPEC, self.requests(["Text 0.", "Text 1."]))

    def test_the_default_description_from_a_checkpoint(self):
        model = Model()
        spec = {**SPEC, "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.object(parler, "load_parler", return_value=(model, tokenizer)) as load,
            patch.object(parler, "checkpoint_file", return_value="/blob") as fetch,
        ):
            batch_parler(spec, self.requests(["Text 0."]))
        self.assertEqual((fetch.call_args.args, load.call_args.args), ((spec,), ("exact", "pinned", "/blob")))
        self.assertEqual(model.calls[0]["input_ids"].item(), len(DESCRIPTION))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(parler, "batch_parler", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_parler(SPEC, self.requests(["Text 0."])[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_parler.batch, batch_parler)


if __name__ == "__main__":
    unittest.main()
