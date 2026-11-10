import os
import unittest
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import moss_tts_nano
from examples.speech.models.moss_tts_nano import batch_moss_tts_nano, synthesize_moss_tts_nano

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"audio_temperature": 0.6}}


class Model:
    """A stereo take of 2 samples, the frame cap, a capped chunk of two, nothing, then a failure."""

    def __init__(self):
        self.calls = []

    def inference(self, **settings):
        self.calls.append(dict(draw=torch.rand(1).item(), **settings))
        if len(self.calls) == 5:
            raise ValueError("voice_clone mode requires prompt_audio_path.")
        frames, chunks, samples = [(1, 1, 2), (375, 1, 2), (400, 2, 2), (0, 1, 0)][len(self.calls) - 1]
        return {
            "sample_rate": 48000,
            "audio_token_ids": torch.zeros((frames, 16), dtype=torch.long),
            "waveform": torch.tensor([[0.2] * samples, [0.4] * samples]),
            "voice_clone_text_chunks": ["chunk"] * chunks,
        }


class MossTtsNanoTests(unittest.TestCase):
    def requests(self, count, reference="/ref.wav"):
        voice = Voice(reference_audio=reference, reference_text="Original.")
        return [SynthesisRequest(f"Text {i}.", "pl", voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_reference_and_failure(self):
        model = Model()
        with patch.object(moss_tts_nano, "load_moss_tts_nano", return_value=model) as load:
            first, capped, chunked, empty, failed = batch_moss_tts_nano(SPEC, self.requests(5))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype), (48000, np.float32))
        np.testing.assert_allclose(first.samples, [0.3, 0.3], rtol=1e-6)
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertEqual(len(chunked.samples), 2)
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        expected = []
        for seed in (43, 44, 45, 46, 47):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call["draw"] for call in model.calls], expected)
        call = model.calls[0]
        self.assertEqual(
            (call["text"], call["mode"], call["prompt_audio_path"], call["do_sample"]),
            ("Text 0.", "voice_clone", "/ref.wav", True),
        )
        self.assertEqual(
            (call["audio_temperature"], call["audio_top_k"], call["max_new_frames"]), (0.6, 25, 375)
        )
        self.assertFalse(os.path.exists(os.path.dirname(call["output_audio_path"])))

    def test_no_reference_is_plain_synthesis_from_a_checkpoint(self):
        model = Model()
        spec = {**SPEC, "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.object(moss_tts_nano, "load_moss_tts_nano", return_value=model) as load,
            patch.object(moss_tts_nano, "checkpoint_file", return_value="/blob") as fetch,
        ):
            batch_moss_tts_nano(spec, self.requests(1, reference=None))
        self.assertEqual((fetch.call_args.args, load.call_args.args), ((spec,), ("exact", "pinned", "/blob")))
        self.assertEqual(
            (model.calls[0]["mode"], model.calls[0]["prompt_audio_path"]), ("continuation", None)
        )

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(
                moss_tts_nano, "batch_moss_tts_nano", return_value=[GenerationLimitError("cap")]
            ) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_moss_tts_nano(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_moss_tts_nano.batch, batch_moss_tts_nano)


if __name__ == "__main__":
    unittest.main()
