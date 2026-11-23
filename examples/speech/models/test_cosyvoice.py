import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import cosyvoice
from examples.speech.models.cosyvoice import batch_cosyvoice, synthesize_cosyvoice

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"speed": 1.2}}


class Model:
    """Takes of two sentences (2 and 3 samples), of none, then a failure."""

    sample_rate = 1000

    def __init__(self):
        self.calls = []
        self.frontend = SimpleNamespace(spk2info={})

    def add_zero_shot_spk(self, prompt_text, prompt_wav, speaker):
        self.frontend.spk2info[speaker] = (prompt_text, prompt_wav)

    def inference_zero_shot(self, text, prompt_text, prompt_wav, zero_shot_spk_id, **settings):
        self.calls.append(
            dict(
                text=text,
                prompt=(prompt_text, prompt_wav),
                speaker=self.frontend.spk2info[zero_shot_spk_id],
                draw=torch.rand(1).item(),
                **settings,
            )
        )
        if len(self.calls) == 3:
            raise AssertionError("wav sample rate 8000 must be greater than 16000")
        for length in [(2, 3), ()][len(self.calls) - 1]:
            yield {"tts_speech": torch.full((1, length), 0.1)}


class CosyVoiceTests(unittest.TestCase):
    def requests(self, count):
        voice = Voice(reference_audio=Path("/ref.wav"), reference_text="Original.")
        return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_reference_and_failure(self):
        model = Model()
        with patch.object(cosyvoice, "load_cosyvoice", return_value=model) as load:
            first, empty, failed = batch_cosyvoice(SPEC, self.requests(3))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (1000, np.float32, 5))
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, AssertionError)
        expected = []
        for seed in (43, 44, 45):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call["draw"] for call in model.calls], expected)
        call = model.calls[0]
        self.assertEqual(call["text"], "Text 0.")
        self.assertEqual(call["prompt"], ("", ""))
        self.assertEqual(
            call["speaker"], ("You are a helpful assistant.<|endofprompt|>Original.", "/ref.wav")
        )
        self.assertEqual(len(model.frontend.spk2info), 1)
        self.assertEqual((call["speed"], call["text_frontend"], call["stream"]), (1.2, True, False))

    def test_a_recording_with_another_transcript_is_another_speaker(self):
        model = Model()
        voices = [Voice(reference_audio=Path("/ref.wav"), reference_text=text) for text in ("One.", "Two.")]
        with patch.object(cosyvoice, "load_cosyvoice", return_value=model):
            batch_cosyvoice(SPEC, [SynthesisRequest("Text.", "en", voice, 1, "test") for voice in voices])
        self.assertEqual([call["speaker"][0][-4:] for call in model.calls], ["One.", "Two."])

    def test_a_voice_without_a_transcript_fails_its_take(self):
        request = SynthesisRequest("Text.", "en", Voice(reference_audio="/ref.wav"), 1, "test")
        with patch.object(cosyvoice, "load_cosyvoice", return_value=Model()):
            (failed,) = batch_cosyvoice(SPEC, [request])
        self.assertIsInstance(failed, TypeError)

    def test_a_checkpoint_reaches_the_loader(self):
        with (
            patch.object(cosyvoice, "load_cosyvoice", return_value=Model()) as load,
            patch.object(cosyvoice, "checkpoint_file", return_value="/weights") as fetch,
        ):
            batch_cosyvoice(SPEC, [])
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/weights"))
        fetch.assert_called_once_with(SPEC)

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(cosyvoice, "batch_cosyvoice", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_cosyvoice(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_cosyvoice.batch, batch_cosyvoice)


if __name__ == "__main__":
    unittest.main()
