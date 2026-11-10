import sys
import unittest
from types import ModuleType, SimpleNamespace
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import voxtral
from examples.speech.models.voxtral import batch_voxtral, synthesize_voxtral

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"max_tokens": 3}}


class Tokenizer:
    def encode_speech_request(self, request):
        return SimpleNamespace(tokens=[request["input"], request["voice"]])


class Omni:
    """Takes of 2 samples, the 3-token cap of 1920-sample frames, nothing, then a failure."""

    def __init__(self):
        self.calls = []
        self.default_sampling_params_list = [
            SimpleNamespace(max_tokens=2048, seed=42, temperature=0.0, extra_args={"cfg_alpha": 9}),
            SimpleNamespace(max_tokens=2048, seed=42, temperature=0.9, extra_args=None),
        ]

    def generate(self, prompts, stages, use_tqdm=True):
        self.calls.append((prompts, stages, use_tqdm))
        if len(self.calls) == 4:
            raise KeyError("no_such_voice")
        return [SimpleNamespace(multimodal_output={"audio": torch.zeros([2, 3840, 0][len(self.calls) - 1])})]


class VoxtralTests(unittest.TestCase):
    def setUp(self):
        speech = ModuleType("mistral_common.protocol.speech.request")
        speech.SpeechRequest = dict
        modules = {name: ModuleType(name) for name in ("mistral_common", "mistral_common.protocol")}
        modules["mistral_common.protocol.speech"] = ModuleType("mistral_common.protocol.speech")
        modules[speech.__name__] = speech
        patcher = patch.dict(sys.modules, modules)
        patcher.start()
        self.addCleanup(patcher.stop)

    def requests(self, count, **parameters):
        voice = Voice(parameters=parameters)
        return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_voice_and_failure(self):
        omni = Omni()
        with patch.object(voxtral, "load_voxtral", return_value=(omni, Tokenizer())) as load:
            first, capped, empty, failed = batch_voxtral(SPEC, self.requests(4))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (24000, np.float32, 2))
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, KeyError)
        prompts, stages, use_tqdm = omni.calls[1]
        self.assertEqual(
            prompts,
            [
                {
                    "prompt_token_ids": ["Text 1.", "casual_male"],
                    "additional_information": {"voice": ["casual_male"]},
                }
            ],
        )
        self.assertEqual(
            [(stage.max_tokens, stage.seed, stage.temperature) for stage in stages],
            [(3, 44, 0.0), (3, 44, 0.9)],
        )
        self.assertEqual(
            (stages[0].extra_args, stages[1].extra_args, use_tqdm), ({"cfg_alpha": 1.2}, None, False)
        )
        self.assertEqual(omni.default_sampling_params_list[0].seed, 42)

    def test_a_named_voice_and_a_checkpoint(self):
        spec = {"model_id": "exact", "revision": "pinned", "checkpoint": {"project": "tts", "id": "step-1"}}
        omni = Omni()
        with (
            patch.object(voxtral, "checkpoint_file", return_value="/blob.safetensors") as fetch,
            patch.object(voxtral, "load_voxtral", return_value=(omni, Tokenizer())) as load,
        ):
            batch_voxtral(spec, self.requests(1, voice="neutral_female"))
        self.assertEqual(fetch.call_args.args, (spec,))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/blob.safetensors"))
        prompts, stages, _ = omni.calls[0]
        self.assertEqual(prompts[0]["additional_information"], {"voice": ["neutral_female"]})
        self.assertEqual(stages[0].max_tokens, 2048)

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(voxtral, "batch_voxtral", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_voxtral(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_voxtral.batch, batch_voxtral)


if __name__ == "__main__":
    unittest.main()
