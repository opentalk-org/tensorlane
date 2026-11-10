import sys
import unittest
import warnings
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import indextts25
from examples.speech.models.indextts25 import batch_indextts25, load_indextts25, synthesize_indextts25

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"max_mel_tokens": 800}}


class Model:
    """A take of 2 samples, then the mel-token cap."""

    def __init__(self):
        self.calls = []

    def infer(self, **settings):
        self.calls.append(settings)
        if len(self.calls) == 2:
            warnings.warn(
                "WARN: generation stopped due to exceeding `max_mel_tokens` (800).",
                RuntimeWarning,
                stacklevel=2,
            )
        return 22050, np.full((2, 1), 16384, dtype=np.int16)


class IndexTTS25Tests(unittest.TestCase):
    def requests(self, count):
        voice = Voice(reference_audio="/ref.wav", reference_text="Original.")
        return [SynthesisRequest(f"Text {i}.", "pl", voice, 43 + i, "test") for i in range(count)]

    def test_the_takes_are_the_index_tts_2_code_with_the_language(self):
        model = Model()
        spec = {**SPEC, "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.object(indextts25, "load_indextts25", return_value=model) as load,
            patch.object(indextts25, "checkpoint_file", return_value="/weights.pth"),
        ):
            first, capped = batch_indextts25(spec, self.requests(2))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/weights.pth"))
        self.assertEqual(
            (first.sample_rate, first.samples.dtype, first.samples.tolist()), (22050, np.float32, [0.5, 0.5])
        )
        self.assertIsInstance(capped, GenerationLimitError)
        call = model.calls[0]
        self.assertEqual(
            (call["text"], call["spk_audio_prompt"], call["lang"]), ("Text 0.", "/ref.wav", "pl")
        )
        self.assertEqual((call["max_mel_tokens"], call["temperature"]), (800, 0.8))

    def test_the_loader_builds_the_2_5_runtime_in_bfloat16(self):
        runtime = SimpleNamespace(IndexTTS2="runtime")
        with (
            patch.dict(sys.modules, {"indextts": SimpleNamespace(), "indextts.infer_v2_5": runtime}),
            patch.object(indextts25, "index_model", return_value="model") as build,
        ):
            self.assertEqual(load_indextts25("exact", "pinned", None), "model")
        self.assertEqual(build.call_args.args, ("runtime", "exact", "pinned", None))
        self.assertEqual(build.call_args.kwargs, {"use_bf16": True})

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(indextts25, "batch_indextts25", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_indextts25(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_indextts25.batch, batch_indextts25)


if __name__ == "__main__":
    unittest.main()
