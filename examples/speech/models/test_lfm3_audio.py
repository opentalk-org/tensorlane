import unittest
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import lfm3_audio
from examples.speech.models.lfm3_audio import batch_lfm3_audio, synthesize_lfm3_audio

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"max_new_tokens": 6}}


class Inputs(dict):
    def to(self, device):
        return Inputs(self, device=device)


class Processor:
    def apply_chat_template(self, conversation, **options):
        return Inputs(conversation=conversation, options=options)


class Model:
    """Takes of 3 frames, the 6 frames of the cap, no frame, then a failure."""

    device = "cpu"

    def __init__(self):
        self.calls = []

    def generate(self, **settings):
        self.calls.append(dict(draw=torch.rand(1).item(), grad=torch.is_grad_enabled(), **settings))
        if len(self.calls) == 4:
            raise ValueError("out of memory")
        frames = [3, 6, 0][len(self.calls) - 1]
        return SimpleNamespace(
            audio_codes=torch.zeros(1, 12, 8, dtype=torch.long), audio_lengths=torch.tensor([frames])
        )


class Codec:
    def __init__(self):
        self.decoded = []

    def decode(self, codes):
        self.decoded.append(codes)
        return SimpleNamespace(audio_values=torch.full((1, 5 * codes.shape[2]), 0.1, dtype=torch.bfloat16))


def requests(count, language="pl", **parameters):
    voice = Voice(parameters=parameters)
    return [SynthesisRequest(f"Text {i}.", language, voice, 43 + i, "test") for i in range(count)]


class LFM3AudioTests(unittest.TestCase):
    def test_each_take_has_its_seed_voice_cap_and_failure(self):
        model, codec = Model(), Codec()
        loaded = (model, Processor(), codec)
        with patch.object(lfm3_audio, "load_lfm3_audio", return_value=loaded) as load:
            first, capped, empty, failed = batch_lfm3_audio(SPEC, requests(4, voice="male"))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual(
            (first.sample_rate, first.samples.dtype, len(first.samples)), (24000, np.float32, 15)
        )
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        self.assertEqual([tuple(codes.shape) for codes in codec.decoded], [(1, 12, 3)])
        expected = []
        for seed in (43, 44, 45, 46):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call["draw"] for call in model.calls], expected)
        call = model.calls[0]
        self.assertEqual(
            call["conversation"],
            [
                {"role": "system", "content": "Perform TTS in Polish using a male voice."},
                {"role": "user", "content": "Text 0."},
                {"role": "assistant", "content": "<|audio_start|>"},
            ],
        )
        self.assertEqual(
            (call["device"], call["grad"], call["return_dict_in_generate"]), ("cpu", False, True)
        )
        self.assertTrue(call["options"]["continue_final_message"])
        self.assertEqual(
            (call["max_new_tokens"], call["audio_top_k"], call["audio_temperature"]), (6, 128, 1.0)
        )

    def test_default_voice_language_and_checkpoint(self):
        model = Model()
        spec = {"model_id": "exact", "revision": "pinned", "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.object(lfm3_audio, "checkpoint_file", return_value="/step-1.safetensors") as fetch,
            patch.object(lfm3_audio, "load_lfm3_audio", return_value=(model, Processor(), Codec())) as load,
        ):
            batch_lfm3_audio(spec, requests(1, "en"))
        self.assertEqual(fetch.call_args.args, (spec,))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/step-1.safetensors"))
        system = model.calls[0]["conversation"][0]["content"]
        self.assertEqual(system, "Perform TTS in American English using a female voice.")
        self.assertEqual(model.calls[0]["max_new_tokens"], 256)

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(lfm3_audio, "batch_lfm3_audio", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_lfm3_audio(SPEC, requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_lfm3_audio.batch, batch_lfm3_audio)


if __name__ == "__main__":
    unittest.main()
