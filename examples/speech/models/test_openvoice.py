import types
import unittest
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import openvoice
from examples.speech.models.openvoice import batch_openvoice, synthesize_openvoice

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"speed": 1.2, "tau": 0.5}}


class Base:
    def __init__(self):
        self.calls = []

    def tts_to_file(self, text, speaker, path, **settings):
        self.calls.append(dict(text=text, speaker=speaker, path=path, draw=torch.rand(1).item(), **settings))


class Converter:
    """Takes of 2 samples and of nothing, then a failure."""

    device = "cpu"
    hps = types.SimpleNamespace(data=types.SimpleNamespace(sampling_rate=22050))

    def __init__(self):
        self.extracted, self.calls = [], []

    def extract_se(self, reference):
        self.extracted.append(reference)
        return f"tone of {reference}"

    def convert(self, path, **settings):
        self.calls.append(dict(path=path, **settings))
        if len(self.calls) == 3:
            raise ValueError("conversion failed")
        return np.full([2, 0][len(self.calls) - 1], 0.1)


class OpenVoiceTests(unittest.TestCase):
    def requests(self, count, language="en"):
        voice = Voice(reference_audio="/ref.wav", reference_text="Original.")
        return [SynthesisRequest(f"Text {i}.", language, voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_reference_and_failure(self):
        base, converter = Base(), Converter()
        with (
            patch.object(openvoice, "load_openvoice", return_value=(converter, "/hub")) as load,
            patch.object(openvoice, "_base_speaker", return_value=(base, 7, "base tone")) as speaker,
        ):
            first, empty, failed = batch_openvoice(SPEC, self.requests(3))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual(speaker.call_args.args, ("en", "/hub", "cpu"))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (22050, np.float32, 2))
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        expected = []
        for seed in (43, 44, 45):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call["draw"] for call in base.calls], expected)
        self.assertEqual(converter.extracted, ["/ref.wav"])
        spoken, converted = base.calls[0], converter.calls[0]
        self.assertEqual((spoken["text"], spoken["speaker"], spoken["quiet"]), ("Text 0.", 7, True))
        self.assertEqual((spoken["speed"], spoken["noise_scale"]), (1.2, 0.6))
        self.assertNotIn("tau", spoken)
        self.assertEqual(
            (converted["path"], converted["src_se"], converted["tgt_se"], converted["tau"]),
            (spoken["path"], "base tone", "tone of /ref.wav", 0.5),
        )

    def test_a_failure_of_the_device_fails_the_batch(self):
        converter = Converter()
        converter.extract_se = lambda reference: (_ for _ in ()).throw(RuntimeError("CUDA out of memory."))
        with (
            patch.object(openvoice, "load_openvoice", return_value=(converter, "/hub")),
            patch.object(openvoice, "_base_speaker", return_value=(Base(), 7, "base tone")),
            self.assertRaisesRegex(RuntimeError, "CUDA out of memory"),
        ):
            batch_openvoice(SPEC, self.requests(2))

    def test_a_language_without_a_base_speaker_fails_its_take(self):
        with patch.object(openvoice, "load_openvoice", return_value=(Converter(), "/hub")):
            (failed,) = batch_openvoice(SPEC, self.requests(1, language="pl"))
        self.assertIsInstance(failed, KeyError)

    def test_a_checkpoint_reaches_the_loader(self):
        spec = {**SPEC, "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.object(openvoice, "load_openvoice", return_value=(Converter(), "/hub")) as load,
            patch.object(openvoice, "checkpoint_file", return_value="/blob") as fetch,
        ):
            batch_openvoice(spec, [])
        self.assertEqual((fetch.call_args.args, load.call_args.args), ((spec,), ("exact", "pinned", "/blob")))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(openvoice, "batch_openvoice", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_openvoice(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_openvoice.batch, batch_openvoice)


if __name__ == "__main__":
    unittest.main()
