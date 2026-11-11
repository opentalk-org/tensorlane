import sys
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import luxtts
from examples.speech.models.luxtts import batch_luxtts, synthesize_luxtts

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"t_shift": 0.9}}


class Model:
    """Takes of 2 samples, nothing, then a failure."""

    def __init__(self):
        self.calls = []

    def generate_speech(self, text, prompt, **settings):
        self.calls.append(dict(text=text, prompt=prompt, draw=torch.rand(1).item(), **settings))
        if len(self.calls) == 3:
            raise ValueError("no tokens")
        return torch.full((1, [2, 0][len(self.calls) - 1]), 0.1)


def requests(count):
    voice = Voice(reference_audio="/ref.wav", reference_text="Original.")
    return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]


class LuxTTSTests(unittest.TestCase):
    def test_each_take_has_its_seed_reference_and_failure(self):
        model = Model()
        with patch.object(luxtts, "load_luxtts", return_value=(model, "prompt of {}".format)) as load:
            first, empty, failed = batch_luxtts(SPEC, requests(3))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (48000, np.float32, 2))
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        expected = []
        for seed in (43, 44, 45):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call["draw"] for call in model.calls], expected)
        call = model.calls[0]
        self.assertEqual((call["text"], call["prompt"]), ("Text 0.", "prompt of /ref.wav"))
        self.assertEqual((call["t_shift"], call["num_steps"], call["guidance_scale"]), (0.9, 4, 3.0))

    def test_smooth_output_is_24_khz_and_a_checkpoint_reaches_the_loader(self):
        spec = {
            **SPEC,
            "inference": {"return_smooth": True},
            "checkpoint": {"project": "tts", "id": "step-1"},
        }
        with (
            patch.object(luxtts, "checkpoint_file", return_value="/step-1.pt") as fetch,
            patch.object(luxtts, "load_luxtts", return_value=(Model(), "prompt of {}".format)) as load,
        ):
            (audio,) = batch_luxtts(spec, requests(1))
        self.assertEqual(fetch.call_args.args, (spec,))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/step-1.pt"))
        self.assertEqual(audio.sample_rate, 24000)

    def test_the_prompt_is_the_whole_reference_encoded_once(self):
        class LuxTTS:
            def __init__(self, path, device):
                self.path, self.device, self.encoded = path, device, []

            def encode_prompt(self, path, duration):
                self.encoded.append((path, duration))
                return f"prompt of {path}"

        modules = {
            "zipvoice": SimpleNamespace(),
            "zipvoice.luxvoice": SimpleNamespace(LuxTTS=LuxTTS),
            "huggingface_hub": SimpleNamespace(snapshot_download=lambda model_id, revision: f"/{revision}"),
        }
        with patch.dict(sys.modules, modules), patch.object(torch.cuda, "is_available", return_value=False):
            model, prompt = luxtts.load_luxtts.__wrapped__("exact", "pinned", None)
        self.assertEqual((model.path, model.device), ("/pinned", "cpu"))
        self.assertEqual(
            [prompt("/a.wav"), prompt("/a.wav"), prompt("/b.wav")][::2],
            ["prompt of /a.wav", "prompt of /b.wav"],
        )
        self.assertEqual(model.encoded, [("/a.wav", None), ("/b.wav", None)])

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(luxtts, "batch_luxtts", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_luxtts(SPEC, requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_luxtts.batch, batch_luxtts)


if __name__ == "__main__":
    unittest.main()
