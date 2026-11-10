import sys
import unittest
from types import ModuleType, SimpleNamespace
from unittest.mock import patch

import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import ming
from examples.speech.models.ming import batch_ming, synthesize_ming

SPEC = {"source": "/source", "inference": {"max_frames": 20}}


class MingTests(unittest.TestCase):
    def run_batch(self, voices, lengths):
        calls = {}

        def generate(model, prefixes, history, settings):
            calls.update(prefixes=prefixes, history=history, settings=settings)
            return [torch.zeros(length, 4) for length in lengths]

        def clone(loaded, request):
            if not request.voice.reference_text:
                raise ValueError("no transcript")
            return ["clone"], torch.zeros(1, 4)

        loaded = SimpleNamespace(
            config=dict(inference=dict(max_frames=500, seed=17), vae=dict(hop=2, sample_rate=24000)),
            device=torch.device("cpu"),
            model=None,
            vae=SimpleNamespace(decoder=lambda latent: torch.full((1, latent.shape[1] * 8 + 5), 0.1)),
        )
        train = ModuleType("traintts.train_ming")
        train.generate = generate
        requests = [SynthesisRequest("Text.", "en", voice, 43 + i, "test") for i, voice in enumerate(voices)]
        with (
            patch.dict(sys.modules, {"traintts": ModuleType("traintts"), "traintts.train_ming": train}),
            patch.object(ming, "load_ming", return_value=loaded) as load,
            patch.object(ming, "_clone_prefix", side_effect=clone),
            patch.object(ming, "_native_prefix", return_value=(["native"], torch.zeros(1, 4))),
        ):
            return load, calls, batch_ming(SPEC, requests)

    def test_batch_keeps_each_take_or_its_failure(self):
        cloned = Voice(reference_audio="/ref.wav", reference_text="Original.")
        voices = [
            cloned,
            Voice(reference_audio="/ref.wav"),
            Voice(parameters={"ming": {"task": "IP"}}),
            cloned,
        ]
        load, calls, (first, untranscribed, capped, short) = self.run_batch(voices, [10, 20, 3])
        self.assertEqual((first.sample_rate, len(first.samples)), (24000, 80))
        self.assertIsInstance(untranscribed, ValueError)
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIsInstance(short, ValueError)
        self.assertEqual(calls["prefixes"], ["clone", "native", "clone"])
        self.assertEqual(tuple(calls["history"].shape), (3, 4))
        self.assertEqual((calls["settings"]["max_frames"], calls["settings"]["seed"]), (20, 17))
        seeded = [torch.Generator().manual_seed(seed).get_state() for seed in (43, 45, 46)]
        generators = calls["settings"]["generators"]
        self.assertTrue(all(g.get_state().equal(s) for g, s in zip(generators, seeded, strict=True)))
        self.assertEqual(load.call_args.args, ('{"source": "/source"}',))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(ming, "batch_ming", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_ming(SPEC, "request")
        self.assertEqual(batch.call_args.args[1], ["request"])
        self.assertIs(synthesize_ming.batch, batch_ming)


if __name__ == "__main__":
    unittest.main()
