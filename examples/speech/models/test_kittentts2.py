import unittest
from unittest.mock import patch

import numpy as np

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import kittentts2
from examples.speech.models.kittentts2 import batch_kittentts2, synthesize_kittentts2

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"preset": "expressive"}}


class Model:
    """Takes of 2 samples, nothing, then a failure."""

    sample_rate = 24000

    def __init__(self):
        self.calls = []

    def generate(self, text, **settings):
        self.calls.append(dict(text=text, **settings))
        if len(self.calls) == 3:
            raise RuntimeError("the model produced no audio tokens")
        return np.full([2, 0][len(self.calls) - 1], 0.1, dtype=np.float32)


def requests(count, language="pl", **voice):
    return [SynthesisRequest(f"Text {i}.", language, Voice(**voice), 43 + i, "test") for i in range(count)]


class KittenTTS2Tests(unittest.TestCase):
    def test_each_take_has_its_seed_reference_and_failure(self):
        model = Model()
        cloned = requests(3, reference_audio="/ref.wav", reference_text="Original.")
        with patch.object(kittentts2, "load_kittentts2", return_value=model) as load:
            first, empty, failed = batch_kittentts2(SPEC, cloned)
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (24000, np.float32, 2))
        self.assertIs(type(empty), RuntimeError)
        self.assertIn("no audio tokens", str(failed))
        self.assertEqual(
            [call["advanced"] for call in model.calls], [{"seed": seed} for seed in (43, 44, 45)]
        )
        self.assertEqual(
            model.calls[0],
            dict(
                text="Text 0.",
                reference="/ref.wav",
                reference_text="Original.",
                normalize=False,
                advanced={"seed": 43},
                preset="expressive",
                max_new_tokens=1000,
            ),
        )

    def test_a_voice_without_a_recording_is_a_built_in_voice_of_its_language(self):
        model = Model()
        with patch.object(kittentts2, "load_kittentts2", return_value=model):
            batch_kittentts2(
                {"model_id": "exact", "revision": "pinned"},
                requests(1) + requests(1, "en") + requests(1, "en", parameters={"voice": "Kiki"}),
            )
        self.assertEqual([call.get("voice") for call in model.calls], ["PolishNewsAnchor", "Bruno", "Kiki"])
        self.assertEqual([call["normalize"] for call in model.calls], [False, True, True])
        self.assertEqual(model.calls[0]["preset"], "stable")
        self.assertNotIn("reference", model.calls[0])

    def test_checkpoint_row_reaches_the_loader(self):
        spec = {**SPEC, "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.object(kittentts2, "checkpoint_file", return_value="/step-1.safetensors") as fetch,
            patch.object(kittentts2, "load_kittentts2", return_value=Model()) as load,
        ):
            batch_kittentts2(spec, requests(1))
        self.assertEqual(fetch.call_args.args, (spec,))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/step-1.safetensors"))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(kittentts2, "batch_kittentts2", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_kittentts2(SPEC, requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_kittentts2.batch, batch_kittentts2)


if __name__ == "__main__":
    unittest.main()
