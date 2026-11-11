import sys
import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import audio8_realistic
from examples.speech.models.audio8_realistic import (
    _sampler,
    batch_audio8_realistic,
    batch_audio8_transformers,
    synthesize_audio8_realistic,
)

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"max_new_tokens": 4}}


def processor(**prompt):
    if "" in prompt["text"]:
        raise ValueError("text must not be empty")
    return {"prompt": SimpleNamespace(to=lambda device: prompt)}


class Model:
    """Rows of 2 frames, 4 frames without a stop (the cap) and 0 frames; 3 samples a frame."""

    device = "cpu"
    config = SimpleNamespace(codec_sample_rate=44100)

    def __init__(self):
        self.calls = []

    def generate(self, prompt, **settings):
        rows = len(prompt["text"])
        self.calls.append(dict(prompt=prompt, draws=self._sample(torch.zeros(rows, 50)), **settings))
        return SimpleNamespace(codes=[2, 4, 0][:rows], finished=torch.tensor([True, False, True][:rows]))

    def decode_audio(self, codes):
        return torch.full((len(codes), 12), 0.1), torch.tensor([count * 3 for count in codes])


class Audio8RealisticTests(unittest.TestCase):
    def requests(self, count, reference="/ref.wav"):
        voice = Voice(reference_audio=reference, reference_text="Original.")
        return [SynthesisRequest(f"Text {i}.", "pl", voice, 43 + i, "test") for i in range(count)]

    def run_batch(self, requests):
        model = Model()
        with patch.object(audio8_realistic, "load_audio8_realistic", return_value=(processor, model)) as load:
            return model, load, batch_audio8_transformers(SPEC, requests)

    def test_batch_cuts_each_take_and_records_its_failure(self):
        model, load, (first, capped, empty) = self.run_batch(self.requests(3))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (44100, np.float32, 6))
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIs(type(empty), RuntimeError)
        (call,) = model.calls
        self.assertEqual(call["prompt"]["text"], ["Text 0.", "Text 1.", "Text 2."])
        self.assertEqual(call["prompt"]["reference_audio"], ["/ref.wav"] * 3)
        self.assertEqual(call["prompt"]["reference_text"], ["Original."] * 3)
        self.assertEqual((call["max_new_tokens"], call["temperature"], call["top_p"]), (4, 0.8, 0.95))
        self.assertTrue(call["do_sample"] and call["return_dict_in_generate"])
        self.assertFalse(hasattr(model, "_sample"))

    def test_each_row_draws_from_its_own_seed(self):
        model, _, _ = self.run_batch(self.requests(3))
        alone, _, _ = self.run_batch(self.requests(3)[1:2])
        self.assertEqual(model.calls[0]["draws"][1], alone.calls[0]["draws"][0])
        self.assertEqual(len(set(model.calls[0]["draws"].tolist())), 3)
        sample = _sampler([7, 7], "cpu")
        first, second = sample(torch.zeros(2, 50)), sample(torch.zeros(2, 50))
        self.assertEqual((first[0], second[0]), (first[1], second[1]))
        self.assertNotEqual(first[0], second[0])

    def test_takes_without_a_reference_run_apart_and_a_failed_batch_runs_its_takes_one_by_one(self):
        referenced, plain = self.requests(1)[0], self.requests(1, reference=None)[0]
        unspeakable = SynthesisRequest("", "pl", referenced.voice, 50, "test")
        model, _, outputs = self.run_batch([referenced, plain, unspeakable])
        self.assertEqual([len(outputs[0].samples), len(outputs[1].samples)], [6, 6])
        self.assertIsInstance(outputs[2], ValueError)
        self.assertEqual(
            [call["prompt"] for call in model.calls],
            [
                {"text": ["Text 0."], "reference_audio": ["/ref.wav"], "reference_text": ["Original."]},
                {"text": ["Text 0."]},
            ],
        )
        self.assertFalse(hasattr(model, "_sample"))

    def test_loader_pins_the_revision_and_loads_a_checkpoint(self):
        hub, transformers, safetensors = MagicMock(), MagicMock(), MagicMock()
        hub.snapshot_download.return_value = "/snapshot"
        modules = {"huggingface_hub": hub, "transformers": transformers, "safetensors.torch": safetensors}
        self.addCleanup(audio8_realistic.load_audio8_realistic.cache_clear)
        with patch.dict(sys.modules, modules):
            processor, model = audio8_realistic.load_audio8_realistic("exact", "pinned", "/row.safetensors")
        self.assertEqual(hub.snapshot_download.call_args.args, ("exact",))
        self.assertEqual(hub.snapshot_download.call_args.kwargs, {"revision": "pinned"})
        self.assertEqual(transformers.AutoModel.from_pretrained.call_args.args, ("/snapshot",))
        self.assertIs(processor, transformers.AutoProcessor.from_pretrained.return_value)
        safetensors.load_file.assert_called_once_with("/row.safetensors")
        model.load_state_dict.assert_called_once_with(safetensors.load_file.return_value)

    def test_checkpoint_of_the_spec_reaches_the_loader(self):
        model = Model()
        with (
            patch.object(audio8_realistic, "load_audio8_realistic", return_value=(processor, model)) as load,
            patch.object(audio8_realistic, "checkpoint_file", return_value="/row.safetensors"),
        ):
            batch_audio8_transformers(SPEC, self.requests(1))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/row.safetensors"))

    def test_on_cuda_the_takes_are_the_compiled_loop_with_the_cards_sampling(self):
        requests = self.requests(2)
        spec = {**SPEC, "inference": {"temperature": 0.6}}
        with (
            patch.object(torch.cuda, "is_available", return_value=True),
            patch.object(audio8_realistic, "batch_audio8_fast", return_value=["first", "second"]) as fast,
        ):
            self.assertEqual(batch_audio8_realistic(spec, requests), ["first", "second"])
        sent, takes = fast.call_args.args
        self.assertEqual(sent, {**SPEC, "inference": {"temperature": 0.6, "top_p": 0.95, "top_k": 50}})
        self.assertEqual(takes, requests)
        self.assertEqual(spec["inference"], {"temperature": 0.6})

    def test_without_cuda_the_takes_are_the_transformers_batches(self):
        with (
            patch.object(torch.cuda, "is_available", return_value=False),
            patch.object(audio8_realistic, "batch_audio8_transformers", return_value=["take"]) as batch,
        ):
            self.assertEqual(batch_audio8_realistic(SPEC, self.requests(1)), ["take"])
        self.assertEqual(batch.call_args.args[0]["inference"]["max_new_tokens"], 4)

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(
                audio8_realistic, "batch_audio8_realistic", return_value=[GenerationLimitError("cap")]
            ) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_audio8_realistic(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_audio8_realistic.batch, batch_audio8_realistic)


if __name__ == "__main__":
    unittest.main()
