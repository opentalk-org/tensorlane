import sys
import unittest
from types import ModuleType
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import coqui_speakers
from examples.speech.models.coqui_speakers import batch_coqui_speakers, synthesize_coqui_speakers
from examples.speech.models.test_coqui import SPEC, Model, split_module

# The fake model conditions a recording by the length of its path: a speaker is one path's conditioning.
PATHS = {"Ana Florence": "/a", "Andrew Chipper": "/andrew"}


def speakers(model):
    voices = {name: model.clone_voice(path) for name, path in PATHS.items()}
    model.cloned.clear()
    return {
        name: dict(
            gpt_cond_latent=voice["gpt_conditioning_latents"], speaker_embedding=voice["speaker_embedding"]
        )
        for name, voice in voices.items()
    }


def request(text, name="Ana Florence", seed=43):
    return SynthesisRequest(text, "pl", Voice(parameters={"voice": name}), seed, "test")


class CoquiSpeakersTests(unittest.TestCase):
    def setUp(self):
        modules = patch.dict(sys.modules, {"TTS.tts.layers.xtts.tokenizer": split_module()})
        modules.start()
        self.addCleanup(modules.stop)
        gradients = torch.no_grad()
        gradients.__enter__()
        self.addCleanup(gradients.__exit__, None, None, None)

    def batch(self, model, requests, spec=SPEC):
        with (
            patch.object(coqui_speakers, "load_coqui", return_value=model) as load,
            patch.object(coqui_speakers, "_speakers", return_value=speakers(model)) as stored,
        ):
            outputs = batch_coqui_speakers(spec, requests)
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual(stored.call_args.args, ("exact", "pinned"))
        return outputs

    def test_a_take_speaks_in_its_speakers_stored_conditioning(self):
        model = Model()
        texts = ["1", "2345", "31|4", "22"]
        names = ["Ana Florence", "Andrew Chipper", "Andrew Chipper", "Ana Florence"]
        outputs = self.batch(model, [request(text, name) for text, name in zip(texts, names, strict=True)])
        # No recording is conditioned.
        self.assertEqual(model.cloned, [])
        for text, name, audio in zip(texts, names, outputs, strict=True):
            expected = torch.cat([model.greedy(sentence, PATHS[name]) for sentence in text.split("|")])
            self.assertEqual((audio.sample_rate, audio.samples.dtype), (2000, np.float32))
            np.testing.assert_allclose(audio.samples, expected.numpy(), atol=1e-4)
        self.assertFalse(
            np.array_equal(outputs[0].samples[:2], self.batch(model, [request("1", names[1])])[0].samples[:2])
        )

    def test_an_unknown_speaker_fails_its_take(self):
        model = Model()
        unknown, unnamed, good = self.batch(
            model,
            [request("1", "Nobody"), SynthesisRequest("1", "pl", Voice(), 43, "test"), request("1")],
        )
        self.assertIn("no speaker named 'Nobody'", str(unknown))
        self.assertIsInstance(unnamed, ValueError)
        np.testing.assert_allclose(good.samples, model.greedy("1", "/a").numpy(), atol=1e-4)

    def test_each_take_draws_from_its_seed(self):
        model = Model(stop=3.0)
        spec = {**SPEC, "inference": {"temperature": 3.0, "top_k": 6}}
        requests = [request("12", seed=seed) for seed in (43, 44, 43, 45, 46)]
        first, second, again, *_ = outputs = self.batch(model, requests, spec)
        np.testing.assert_allclose(first.samples, again.samples, atol=1e-4)
        self.assertGreater(len({audio.samples.tobytes() for audio in outputs}), 2)
        (beside,) = self.batch(model, [request("12", seed=44), request("3451", seed=7)], spec)[:1]
        np.testing.assert_allclose(beside.samples, second.samples, atol=1e-4)

    def test_a_sentence_at_the_cap_fails_its_take(self):
        (capped,) = self.batch(Model(stop=-1e9), [request("12")])
        self.assertIsInstance(capped, GenerationLimitError)

    def test_a_failure_of_the_device_is_raised(self):
        model = Model()

        def broken(latents, g):
            raise RuntimeError("CUDA error: device-side assert triggered")

        model.hifigan_decoder = broken
        with self.assertRaisesRegex(RuntimeError, "CUDA error"):
            self.batch(model, [request("1")])

    def test_the_speakers_come_from_the_pinned_revision(self):
        hub = ModuleType("huggingface_hub")
        hub.hf_hub_download = lambda model_id, name, revision: f"/{model_id}/{revision}/{name}"
        coqui_speakers._speakers.cache_clear()
        self.addCleanup(coqui_speakers._speakers.cache_clear)
        with (
            patch.dict(sys.modules, {"huggingface_hub": hub}),
            patch.object(torch, "load", return_value={"Ana Florence": {}}) as load,
        ):
            self.assertEqual(list(coqui_speakers._speakers("exact", "pinned")), ["Ana Florence"])
            coqui_speakers._speakers("exact", "pinned")
        load.assert_called_once_with("/exact/pinned/speakers_xtts.pth", map_location="cpu", weights_only=True)

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(
                coqui_speakers, "batch_coqui_speakers", return_value=[GenerationLimitError("cap")]
            ) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_coqui_speakers(SPEC, request("1"))
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_coqui_speakers.batch, batch_coqui_speakers)


if __name__ == "__main__":
    unittest.main()
