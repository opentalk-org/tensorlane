import tempfile
import unittest
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import echo
from examples.speech.models.echo import batch_echo, synthesize_echo

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"num_steps": 20, "sequence_length": 3}}
VOICE = Voice(reference_audio="/ref.wav", reference_text="Original.")


class Inference:
    """Takes of 2 samples, the 3 latents of the sequence, nothing, then a failure."""

    def __init__(self):
        self.calls = []

    def sample_euler_cfg_independent_guidances(self, **settings):
        return settings

    def sample_pipeline(self, model, autoencoder, pca, sample, **inputs):
        self.calls.append(dict(parts=(model, autoencoder, pca), settings=sample(), **inputs))
        if len(self.calls) == 4:
            raise ValueError("bad prompt")
        return torch.full((1, 1, [2, 3 * 2048, 0][len(self.calls) - 1]), 0.1), "normalized"


class EchoTests(unittest.TestCase):
    def requests(self, count, voice=VOICE):
        return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]

    def run_batch(self, inference, requests):
        loaded = (inference, "model", "autoencoder", "pca")
        with (
            patch.object(echo, "load_echo", return_value=loaded) as load,
            patch.object(echo, "reference", side_effect=lambda path: f"audio of {path}"),
        ):
            return batch_echo(SPEC, requests), load

    def test_each_take_has_its_seed_reference_and_failure(self):
        inference = Inference()
        (first, capped, empty, failed), load = self.run_batch(inference, self.requests(4))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (44100, np.float32, 2))
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        self.assertEqual([call["rng_seed"] for call in inference.calls], [43, 44, 45, 46])
        call = inference.calls[0]
        self.assertEqual(call["parts"], ("model", "autoencoder", "pca"))
        self.assertEqual((call["text_prompt"], call["speaker_audio"]), ("Text 0.", "audio of /ref.wav"))
        settings = call["settings"]
        self.assertEqual((settings["num_steps"], settings["cfg_scale_speaker"]), (20, 8.0))
        self.assertEqual((settings["sequence_length"], settings["truncation_factor"]), (3, None))

    def test_a_voice_without_a_reference_has_no_speaker_audio(self):
        inference = Inference()
        self.run_batch(inference, self.requests(1, Voice()))
        self.assertIsNone(inference.calls[0]["speaker_audio"])

    def test_a_reference_is_mono_at_the_codec_rate_with_its_peak_kept(self):
        import soundfile

        with tempfile.TemporaryDirectory() as directory:
            path = f"{directory}/ref.wav"
            soundfile.write(path, np.stack([np.full(22050, 0.5), np.full(22050, 0.25)], axis=1), 22050)
            audio = echo.reference.__wrapped__(path)
        self.assertEqual((tuple(audio.shape), audio.dtype), ((1, 44100), torch.float32))
        self.assertAlmostEqual(float(audio[0, 22050]), 0.375, places=2)

    def test_a_checkpoint_reaches_the_loader(self):
        with (
            patch.object(echo, "load_echo", return_value=(Inference(), None, None, None)) as load,
            patch.object(echo, "checkpoint_file", return_value="/weights") as fetch,
        ):
            batch_echo(SPEC, [])
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/weights"))
        fetch.assert_called_once_with(SPEC)

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(echo, "batch_echo", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_echo(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_echo.batch, batch_echo)


if __name__ == "__main__":
    unittest.main()
