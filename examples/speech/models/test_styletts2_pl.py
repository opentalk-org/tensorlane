import unittest
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import styletts2_pl
from examples.speech.models.styletts2_pl import batch_styletts2_pl, load_styletts2_pl, synthesize_styletts2_pl

SPEC = {"checkpoint": "/weights", "inference": {"diffusion_steps": 10}}
TABLE = {"$": 0, ".": 4, " ": 16, "a": 43, "t": 62, "ɔ": 76, "ʃ": 131, "\u0361": 177}


class StyleTTS2PolishTests(unittest.TestCase):
    def run_batch(self, requests, phonemes=None, positions=512):
        """The batch against a fake model: the phonemizer answers from `phonemes`, a take
        is one sample per token and draws once from the seeded generator."""
        calls = []

        def synthesize(model, tokens, reference, previous, **settings):
            calls.append(
                dict(
                    tokens=tokens,
                    reference=reference,
                    previous=previous,
                    draw=torch.rand(1).item(),
                    **settings,
                )
            )
            return np.full(len(tokens) - 1, 0.1), f"style {len(calls)}"

        model = SimpleNamespace(
            tokens=TABLE,
            positions=positions,
            sample_rate=24000,
            phonemizer=SimpleNamespace(phonemize=lambda texts: [(phonemes or {}).get(texts[0], "ta. ")]),
        )
        with (
            patch.object(styletts2_pl, "load_styletts2_pl", return_value=model) as load,
            patch.object(styletts2_pl, "_style", side_effect=lambda model, path: f"style of {path}"),
            patch.object(styletts2_pl, "_synthesize", side_effect=synthesize),
        ):
            return load, calls, batch_styletts2_pl(SPEC, requests)

    def requests(self, texts, language="pl", reference="/ref"):
        voice = Voice(reference_audio=reference)
        return [SynthesisRequest(text, language, voice, 43 + i, "test") for i, text in enumerate(texts)]

    def test_each_take_has_its_seed_reference_and_settings(self):
        load, calls, (first, second) = self.run_batch(self.requests(["Tak.", "Ta."]))
        self.assertEqual(load.call_args.args, ("/weights",))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (24000, np.float32, 4))
        expected = []
        for seed in (43, 44):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call["draw"] for call in calls], expected)
        call = calls[0]
        self.assertEqual(call["tokens"], [0, 62, 43, 16, 4])
        self.assertEqual((call["reference"], call["previous"]), ("style of /ref", None))
        self.assertEqual(
            (call["alpha"], call["beta"], call["diffusion_steps"], call["embedding_scale"]), (0.3, 0.7, 10, 1)
        )

    def test_a_take_is_spoken_sentence_by_sentence_in_the_style_before(self):
        phonemes = {"Ta!": "ta!", "Tata...": "tata...", "Tak?": "ta?", "”": ""}
        _, calls, (audio,) = self.run_batch(self.requests(["Ta! Tata... Tak? ”"]), phonemes)
        self.assertEqual([call["previous"] for call in calls], [None, "style 1", "style 2"])
        self.assertEqual(calls[1]["tokens"], [0, 62, 43, 62, 43, 16, 4, 4, 4])
        self.assertEqual(len(audio.samples), sum(len(call["tokens"]) - 1 for call in calls))
        torch.manual_seed(43)
        self.assertEqual([call["draw"] for call in calls], torch.rand(3).tolist())

    def test_a_character_outside_the_table_has_no_token(self):
        _, calls, _ = self.run_batch(self.requests(["Tą cz."]), {"Tą cz.": "tɔ\u0303 t\u0361ʃ."})
        self.assertEqual(calls[0]["tokens"], [0, 62, 76, 16, 62, 177, 131, 16, 4])

    def test_a_sentence_over_the_positions_of_the_bert_reaches_the_limit(self):
        requests = self.requests(["Ta. Ta.", "Ta. Tata."])
        _, calls, (short, long) = self.run_batch(requests, {"Tata.": "tata."}, positions=5)
        self.assertEqual(len(short.samples), 8)
        self.assertIs(type(long), GenerationLimitError)
        self.assertEqual(len(calls), 2)

    def test_a_text_without_phonemes_returns_no_audio(self):
        _, calls, (empty,) = self.run_batch(self.requests(["”"]), {"”": ""})
        self.assertIs(type(empty), RuntimeError)
        self.assertEqual(calls, [])

    def test_another_language_or_no_reference_fails_its_take(self):
        english, unvoiced = self.requests(["Yes."], language="en") + self.requests(["Tak."], reference=None)
        _, calls, (first, second) = self.run_batch([english, unvoiced])
        self.assertIsInstance(first, ValueError)
        self.assertIn("'en'", str(first))
        self.assertIsInstance(second, ValueError)
        self.assertEqual(calls, [])

    def test_no_checkpoint_is_an_error(self):
        with self.assertRaisesRegex(ValueError, "no published weights"):
            load_styletts2_pl(None)

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(
                styletts2_pl, "batch_styletts2_pl", return_value=[GenerationLimitError("cap")]
            ) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_styletts2_pl(SPEC, self.requests(["Tak."])[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_styletts2_pl.batch, batch_styletts2_pl)


if __name__ == "__main__":
    unittest.main()
