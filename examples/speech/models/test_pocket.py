import sys
import unittest
from types import ModuleType, SimpleNamespace
from unittest.mock import patch

import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import pocket
from examples.speech.models.pocket import batch_pocket, synthesize_pocket

SPEC = {"source": "/source", "inference": {"max_frames": 20}}


def module(name, **members):
    made = ModuleType(name)
    vars(made).update(members)
    return made


class PocketTests(unittest.TestCase):
    def run_batch(self, texts, lengths):
        calls = {}

        def generate(model, tokens, language, modality, voices, styles, max_frames, *settings, generators):
            calls.update(tokens=tokens, max_frames=max_frames, settings=settings, generators=generators)
            return [torch.zeros(length, 4) for length in lengths]

        def prepare(loaded, request):
            if not request.text:
                raise ValueError("no phonemes")
            batch = dict(text_tokens=[request.text], language=torch.zeros(1), modality=torch.zeros(1))
            return batch, torch.zeros(3, 4), torch.zeros(1, 2)

        mimi = SimpleNamespace(
            sample_rate=24000,
            decode_from_latent=lambda latent, state: torch.full((1, 1, latent.shape[1] * 2), 0.1),
        )
        loaded = SimpleNamespace(
            config=dict(
                inference=dict(
                    max_frames=500,
                    temperature=0.7,
                    n_steps=1,
                    cfg_coef=2.0,
                    voice_cfg_coef=1.0,
                    eos_threshold=-4.0,
                    eos_countdown=2,
                )
            ),
            device=torch.device("cpu"),
            model=None,
            mimi=mimi,
            ratio=2,
        )
        modules = {
            "traintts": module("traintts"),
            "traintts.modules": module("traintts.modules"),
            "traintts.modules.flow_lm": module("traintts.modules.flow_lm", init_states=lambda *a: None),
            "traintts.train_pocket": module("traintts.train_pocket", generate=generate),
        }
        voice = Voice(reference_audio="/ref.wav", reference_text="Original.")
        requests = [SynthesisRequest(text, "en", voice, 43 + i, "test") for i, text in enumerate(texts)]
        with (
            patch.dict(sys.modules, modules),
            patch.object(pocket, "load_pocket", return_value=loaded) as load,
            patch.object(pocket, "_prepare", side_effect=prepare),
        ):
            return load, calls, batch_pocket(SPEC, requests)

    def test_batch_keeps_each_take_or_its_failure(self):
        load, calls, (first, unprepared, capped, short) = self.run_batch(["a", "", "c", "d"], [10, 20, 3])
        self.assertEqual((first.sample_rate, len(first.samples)), (24000, 20))
        self.assertIsInstance(unprepared, ValueError)
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIsInstance(short, ValueError)
        self.assertEqual(calls["tokens"], ["a", "c", "d"])
        self.assertEqual((calls["max_frames"], calls["settings"][0]), (20, 0.7))
        seeded = [torch.Generator().manual_seed(seed).get_state() for seed in (43, 45, 46)]
        self.assertTrue(all(g.get_state().equal(s) for g, s in zip(calls["generators"], seeded, strict=True)))
        self.assertEqual(load.call_args.args, ('{"source": "/source"}',))

    def test_unknown_inference_setting_fails(self):
        with patch.dict(SPEC, inference={"steps": 3}), self.assertRaisesRegex(ValueError, "Unknown Pocket"):
            self.run_batch(["a"], [10])

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(pocket, "batch_pocket", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_pocket(SPEC, "request")
        self.assertEqual(batch.call_args.args[1], ["request"])
        self.assertIs(synthesize_pocket.batch, batch_pocket)


if __name__ == "__main__":
    unittest.main()
