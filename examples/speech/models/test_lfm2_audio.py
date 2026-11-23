import sys
import types
import unittest
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import lfm2_audio
from examples.speech.models.lfm2_audio import batch_lfm2_audio, synthesize_lfm2_audio

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"audio_top_k": 32}}
FRAME, END = torch.full((8,), 7), torch.full((8,), 2048)


class ChatState(dict):
    def __init__(self, processor):
        super().__init__(turns=[])

    def new_turn(self, role):
        self["turns"].append([role, ""])

    def add_text(self, text):
        self["turns"][-1][1] += text

    def end_turn(self):
        self["turns"][-1].append("end")


class Model:
    """Takes of 3 frames, 3 frames without the closing one, the closing frame alone, then a failure."""

    def __init__(self):
        self.calls = []

    def generate_sequential(self, **settings):
        self.calls.append(dict(draw=torch.rand(1).item(), **settings))
        if len(self.calls) == 4:
            raise ValueError("out of memory")
        yield torch.tensor([128])
        yield from [[FRAME, FRAME, FRAME, END], [FRAME, FRAME, FRAME], [END]][len(self.calls) - 1]


class Processor:
    def __init__(self):
        self.decoded = []

    def decode(self, codes):
        self.decoded.append(codes)
        return torch.full((1, 5 * codes.shape[2]), 0.1, dtype=torch.bfloat16)


def requests(count, **parameters):
    voice = Voice(parameters=parameters)
    return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]


class LFM2AudioTests(unittest.TestCase):
    def setUp(self):
        package = types.ModuleType("liquid_audio")
        package.ChatState = ChatState
        modules = patch.dict(sys.modules, {"liquid_audio": package})
        modules.start()
        self.addCleanup(modules.stop)

    def test_each_take_has_its_seed_voice_cap_and_failure(self):
        model, processor = Model(), Processor()
        with patch.object(lfm2_audio, "load_lfm2_audio", return_value=(model, processor)) as load:
            first, capped, empty, failed = batch_lfm2_audio(SPEC, requests(4, voice="UK male"))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual(
            (first.sample_rate, first.samples.dtype, len(first.samples)), (24000, np.float32, 15)
        )
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        self.assertEqual([tuple(codes.shape) for codes in processor.decoded], [(1, 8, 3)])
        expected = []
        for seed in (43, 44, 45, 46):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call["draw"] for call in model.calls], expected)
        call = model.calls[0]
        self.assertEqual(
            call["turns"],
            [
                ["system", "Perform TTS. Use the UK male voice.", "end"],
                ["user", "Text 0.", "end"],
                ["assistant", ""],
            ],
        )
        self.assertEqual(
            (call["max_new_tokens"], call["audio_temperature"], call["audio_top_k"]), (512, 0.8, 32)
        )

    def test_default_voice_and_checkpoint(self):
        model = Model()
        spec = {"model_id": "exact", "revision": "pinned", "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.object(lfm2_audio, "checkpoint_file", return_value="/step-1.safetensors") as fetch,
            patch.object(lfm2_audio, "load_lfm2_audio", return_value=(model, Processor())) as load,
        ):
            batch_lfm2_audio(spec, requests(1))
        self.assertEqual(fetch.call_args.args, (spec,))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/step-1.safetensors"))
        self.assertEqual(model.calls[0]["turns"][0][1], "Perform TTS. Use the US female voice.")
        self.assertEqual(model.calls[0]["audio_top_k"], 64)

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(lfm2_audio, "batch_lfm2_audio", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_lfm2_audio(SPEC, requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_lfm2_audio.batch, batch_lfm2_audio)


if __name__ == "__main__":
    unittest.main()
