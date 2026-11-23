import sys
import types
import unittest
from dataclasses import dataclass
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import magpie
from examples.speech.models.magpie import batch_magpie, synthesize_magpie

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"temperature": 0.6}}
MULTINOMIAL = torch.multinomial


@dataclass
class Parameters:
    temperature: float = 0.7
    topk: int = 80


def chunk_text_for_inference(text, language, tokenizer_name, text_tokenizer, eos_token_id):
    """A chunk per sentence; the token of a sentence is its number of characters."""
    if language != "en":
        raise ValueError(f"no tokenizer for {language}")
    sentences = [sentence for sentence in text.split(".") if sentence]
    return (
        [torch.tensor([len(sentence), eos_token_id]) for sentence in sentences],
        [2] * len(sentences),
        sentences,
    )


def stack_tensors(tensors, max_lens):
    return torch.stack(tensors)


UTILS = types.SimpleNamespace(
    chunk_text_for_inference=chunk_text_for_inference,
    get_tokenizer_for_language=lambda language, tokenizers: tokenizers[0],
    stack_tensors=stack_tensors,
)


class Model:
    """Each chunk of text gives a row two frames of one code, drawn from 10; a text of 9
    characters gives none, one of 13 fails its call."""

    device = "cpu"
    output_sample_rate = 1000
    eos_id = 1
    use_kv_cache_for_inference = True
    tokenizer = types.SimpleNamespace(tokenizers={"english": None})

    def __init__(self):
        self.calls = []
        self.caches = []
        self.decoder = types.SimpleNamespace(reset_cache=lambda use_cache: self.caches.append(use_cache))
        self._codec_helper = types.SimpleNamespace(codes_to_audio=self.audio)

    def create_chunk_state(self, batch_size):
        return {"rows": batch_size}

    def generate_speech(self, batch, **options):
        self.calls.append(dict(batch, parameters=self.inference_parameters, **options))
        if (batch["text"][:, 0] == 13).any():
            raise ValueError("speaker_indices values must be in range")
        rows = len(batch["text"])
        # With guidance the model draws for the takes and their unconditional copies.
        drawn = torch.multinomial(torch.full((2 * rows, 10), 0.1), 2)[:rows]
        lengths = torch.where(batch["text"][:, 0] == 9, 0, 2)
        return types.SimpleNamespace(predicted_codes=drawn[:, None, :], predicted_codes_lens=lengths)

    def audio(self, codes, lengths):
        return codes[:, 0].float() / 10, lengths, codes


class MagpieTests(unittest.TestCase):
    def setUp(self):
        modules = {
            name: types.ModuleType(name)
            for name in (
                "nemo",
                "nemo.collections",
                "nemo.collections.tts",
                "nemo.collections.tts.parts",
                "nemo.collections.tts.parts.utils",
            )
        }
        modules["nemo.collections.tts.parts.utils.tts_dataset_utils"] = UTILS
        patcher = patch.dict(sys.modules, modules)
        patcher.start()
        self.addCleanup(patcher.stop)

    def requests(self, texts, language="en", **parameters):
        voice = Voice(parameters=parameters)
        return [SynthesisRequest(text, language, voice, 43 + i, "test") for i, text in enumerate(texts)]

    def batch(self, spec, requests, model=None):
        model = model or Model()
        with patch.object(magpie, "load_magpie", return_value=(model, Parameters())) as load:
            return batch_magpie(spec, requests), model, load

    def test_each_take_has_its_voice_chunks_and_failure(self):
        texts = ["One two.", "One. Two.", "Nine char.", "Thirteen long."]
        requests = self.requests(texts, voice="Sofia") + self.requests(["Tekst."], "pl")
        (first, long, empty, failed, polish), model, load = self.batch(SPEC, requests)
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (1000, np.float32, 2))
        self.assertEqual(len(long.samples), 4)
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        self.assertIsInstance(polish, ValueError)
        # The takes of one chunk decode together, and again one by one when their call fails;
        # then the take of two chunks.
        self.assertEqual([len(call["text"]) for call in model.calls], [3, 1, 1, 1, 1, 1])
        self.assertEqual(model.caches, [True, True, True, True, False])
        call = model.calls[0]
        self.assertEqual((call["speaker_indices"], call["text_lens"].tolist()), ([4, 4, 4], [2, 2, 2]))
        self.assertEqual((call["chunk_state"], call["end_of_text"]), ({"rows": 3}, [True] * 3))
        self.assertTrue(call["beginning_of_text"] and call["use_cfg"])
        self.assertTrue(call["use_local_transformer_for_inference"])
        self.assertEqual(call["parameters"], Parameters(temperature=0.6))
        first_chunk, second_chunk = model.calls[-2:]
        self.assertEqual((first_chunk["end_of_text"], first_chunk["beginning_of_text"]), ([False], True))
        self.assertEqual((second_chunk["end_of_text"], second_chunk["beginning_of_text"]), ([True], False))
        self.assertIs(torch.multinomial, MULTINOMIAL)

    def test_a_take_draws_from_its_own_seed_in_any_batch(self):
        requests = self.requests(["One two.", "Six or seven."])
        (_, together), _, _ = self.batch(SPEC, requests)
        (alone,), _, _ = self.batch(SPEC, requests[1:])
        (other_seed,), _, _ = self.batch(SPEC, self.requests(["Six or seven."]))
        self.assertTrue(np.array_equal(together.samples, alone.samples))
        self.assertFalse(np.array_equal(together.samples, other_seed.samples))

    def test_the_default_voice_an_unknown_voice_and_a_checkpoint(self):
        spec = {"model_id": "exact", "revision": "pinned", "checkpoint": {"project": "tts", "id": "step-1"}}
        requests = self.requests(["One two."]) + self.requests(["One two."], voice="default")
        with patch.object(magpie, "checkpoint_file", return_value="/step.nemo"):
            (audio, unknown), model, load = self.batch(spec, requests)
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/step.nemo"))
        self.assertEqual(len(audio.samples), 2)
        self.assertIsInstance(unknown, KeyError)
        self.assertEqual(
            (model.calls[0]["speaker_indices"], model.calls[0]["parameters"]), ([0], Parameters())
        )

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(magpie, "batch_magpie", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_magpie(SPEC, self.requests(["Text."])[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_magpie.batch, batch_magpie)


if __name__ == "__main__":
    unittest.main()
