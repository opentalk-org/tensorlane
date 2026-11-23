import unittest
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import dots_tts
from examples.speech.models.dots_tts import batch_dots_tts, synthesize_dots_tts

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"num_steps": 4}}
VOICE = Voice(reference_audio="/ref.wav", reference_text="Original.")


class Runtime:
    """Patches of 10 samples, 20 of them at most, 7 of them a transcribed prompt: takes of
    2 samples, 12 patches, nothing, then a failure."""

    sample_rate = 1000
    max_generate_length = 20
    model = SimpleNamespace(config=SimpleNamespace(patch_size=2), hop_size=5)

    def __init__(self):
        self.calls = []
        self.loaded = []

    def _load_prompt_audio(self, path):
        self.loaded.append(path)
        return path

    def _estimate_prompt_audio_patch_count(self, prompt_audio, prompt_text):
        return 7 if prompt_text else 0

    def generate(self, **settings):
        self.calls.append(dict(draw=torch.rand(1).item(), **settings))
        if len(self.calls) == 4:
            raise ValueError("Unsupported language='xx'")
        audio = torch.full((1, 1, [2, 120, 0][len(self.calls) - 1]), 0.1, dtype=torch.bfloat16)
        return {"audio": audio, "sample_rate": 1000}


class DotsTtsTests(unittest.TestCase):
    def requests(self, count, voice=VOICE):
        return [SynthesisRequest(f"Text {i}.", "pl", voice, 43 + i, "test") for i in range(count)]

    def run_batch(self, runtime, requests):
        with patch.object(dots_tts, "load_dots_tts", return_value=(runtime, torch.manual_seed)) as load:
            return batch_dots_tts(SPEC, requests), load

    def test_each_take_has_its_seed_reference_and_failure(self):
        runtime = Runtime()
        (first, capped, empty, failed), load = self.run_batch(runtime, self.requests(4))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (1000, np.float32, 2))
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        # The takes share one reference: its patches are counted once.
        self.assertEqual(runtime.loaded, ["/ref.wav"])
        expected = []
        for seed in (43, 44, 45, 46):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call["draw"] for call in runtime.calls], expected)
        call = runtime.calls[0]
        self.assertEqual((call["text"], call["language"]), ("Text 0.", "pl"))
        self.assertEqual((call["prompt_audio_path"], call["prompt_text"]), ("/ref.wav", "Original."))
        self.assertEqual((call["num_steps"], call["guidance_scale"], call["speaker_scale"]), (4, 1.2, 1.5))

    def test_a_prompt_without_a_transcript_takes_none_of_the_budget(self):
        runtime = Runtime()
        (_, kept), _ = self.run_batch(runtime, self.requests(2, Voice(reference_audio="/ref.wav")))
        self.assertEqual(len(kept.samples), 120)
        self.assertEqual(runtime.loaded, [])
        self.assertEqual(runtime.calls[0]["prompt_text"], None)

    def test_a_checkpoint_reaches_the_loader(self):
        with (
            patch.object(dots_tts, "load_dots_tts", return_value=(Runtime(), None)) as load,
            patch.object(dots_tts, "checkpoint_file", return_value="/weights") as fetch,
        ):
            batch_dots_tts(SPEC, [])
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/weights"))
        fetch.assert_called_once_with(SPEC)

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(dots_tts, "batch_dots_tts", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_dots_tts(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_dots_tts.batch, batch_dots_tts)


if __name__ == "__main__":
    unittest.main()
