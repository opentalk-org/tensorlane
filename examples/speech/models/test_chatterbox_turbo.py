import sys
import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import chatterbox_turbo
from examples.speech.models.chatterbox_turbo import batch_chatterbox_turbo, synthesize_chatterbox_turbo

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"temperature": 0.6}}


class Model:
    """Takes of 2 samples, the 1000-token cap, nothing, then a failure."""

    sr = 1000
    conds = "built-in voice"

    def __init__(self):
        self.calls, self.encoded = [], []

    def prepare_conditionals(self, path):
        self.encoded.append(path)
        self.conds = f"voice of {path}"

    def generate(self, text, **settings):
        self.calls.append(dict(text=text, voice=self.conds, draw=torch.rand(1).item(), **settings))
        if len(self.calls) == 4:
            raise AssertionError("no audio")
        return torch.full((1, [2, 39960, 0][len(self.calls) - 1]), 0.1)


class ChatterboxTurboTests(unittest.TestCase):
    def requests(self, count):
        voice = Voice(reference_audio="/ref.wav", reference_text="Original.")
        return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_reference_and_failure(self):
        model = Model()
        self.addCleanup(chatterbox_turbo.conditionals.cache_clear)
        loaded = (model, model.conds)
        with patch.object(chatterbox_turbo, "load_chatterbox_turbo", return_value=loaded) as load:
            first, capped, empty, failed = batch_chatterbox_turbo(SPEC, self.requests(4))
            batch_chatterbox_turbo(SPEC, [SynthesisRequest("Text.", "en", Voice(), 1, "test")])
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (1000, np.float32, 2))
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, AssertionError)
        expected = []
        for seed in (43, 44, 45, 46):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call["draw"] for call in model.calls[:4]], expected)
        call = model.calls[0]
        self.assertEqual((call["text"], call["voice"]), ("Text 0.", "voice of /ref.wav"))
        self.assertEqual(model.encoded, ["/ref.wav"])
        self.assertEqual(model.calls[4]["voice"], "built-in voice")
        self.assertEqual((call["temperature"], call["top_k"], call["repetition_penalty"]), (0.6, 1000, 1.2))

    def test_checkpoint_replaces_the_t3_weights(self):
        model = SimpleNamespace(
            t3=MagicMock(),
            sr=1000,
            conds=None,
            generate=lambda text, **settings: torch.zeros(1, 2),
            norm_loudness=lambda wav, sr: wav * np.float64(0.5),
        )
        turbo = MagicMock()
        turbo.ChatterboxTurboTTS.from_local.return_value = model
        hub = MagicMock()
        hub.snapshot_download.return_value = "/snapshot"
        safetensors = MagicMock()
        safetensors.load_file.return_value = {"tfmr.wte.weight": 1, "speech_head.weight": 2}
        modules = {
            "chatterbox": MagicMock(),
            "chatterbox.tts_turbo": turbo,
            "huggingface_hub": hub,
            "safetensors.torch": safetensors,
        }
        self.addCleanup(chatterbox_turbo.load_chatterbox_turbo.cache_clear)
        with (
            patch.dict(sys.modules, modules),
            patch.object(chatterbox_turbo, "checkpoint_file", return_value="/row.safetensors"),
        ):
            batch_chatterbox_turbo(SPEC, [SynthesisRequest("Text.", "en", Voice(), 1, "test")])
        self.assertEqual(hub.snapshot_download.call_args.args, ("exact",))
        self.assertEqual(hub.snapshot_download.call_args.kwargs["revision"], "pinned")
        self.assertEqual(turbo.ChatterboxTurboTTS.from_local.call_args.args[0], "/snapshot")
        safetensors.load_file.assert_called_once_with("/row.safetensors")
        model.t3.load_state_dict.assert_called_once_with({"speech_head.weight": 2})
        self.assertEqual(model.norm_loudness(np.ones(2, dtype=np.float32), 1000).dtype, np.float32)

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(
                chatterbox_turbo, "batch_chatterbox_turbo", return_value=[GenerationLimitError("cap")]
            ) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_chatterbox_turbo(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_chatterbox_turbo.batch, batch_chatterbox_turbo)


if __name__ == "__main__":
    unittest.main()
