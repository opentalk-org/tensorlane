import unittest
from dataclasses import asdict

import numpy as np

from ..pronunciation import (
    NOT_EVALUATED,
    PronunciationCalibration,
    PronunciationScore,
    PronunciationWord,
    acoustic_margin,
    calibrate_pronunciation,
    pronunciation_findings,
    word_pairs,
)
from . import test_scoring_rules as rules


class AcousticTests(unittest.TestCase):
    def test_ctc_margin_ignores_neighboring_sounds_and_rejects_wrong_phone(self):
        frames = np.full((11, 6), -10.0)
        ids = [5, 0, 1, 0, 2, 0, 3, 0, 5, 0, 5]
        frames[np.arange(len(ids)), ids] = 0
        correct = acoustic_margin(frames, [1, 2, 3], 0)
        wrong = acoustic_margin(frames, [1, 4, 3], 0)
        self.assertEqual(correct[0], 0)
        self.assertLess(wrong[0], -3)

    def test_substitutions_remain_available_for_acoustic_scoring(self):
        self.assertEqual(word_pairs(["a", "cat", "sleeps"], ["a", "cap", "sleeps"]), {0: 0, 1: 1, 2: 2})
        self.assertIsNone(word_pairs(["a", "cat", "sleeps"], ["a", "sleeps"])[1])

    def test_reference_calibration_needs_enough_evidence(self):
        self.assertIsNone(calibrate_pronunciation([]).lower)
        score = PronunciationScore("ok", [PronunciationWord(i, "word", score=-0.2) for i in range(40)])
        self.assertEqual(calibrate_pronunciation([score]).lower, -2)
        self.assertEqual(calibrate_pronunciation([{"words": score.words}]).lower, -2)

    def test_low_confidence_is_unresolved(self):
        score = PronunciationScore("ok", [PronunciationWord(0, "word", score=-5, confidence=0.3)])
        found, count, unresolved = pronunciation_findings(score, PronunciationCalibration(-2, 40))
        self.assertEqual((found, count, unresolved), ([], 1, 1))

    def test_a_short_word_is_neither_scored_nor_unresolved(self):
        score = PronunciationScore("ok", [PronunciationWord(0, "the", reason=NOT_EVALUATED)])
        self.assertEqual(pronunciation_findings(score, PronunciationCalibration(-2, 40)), ([], 0, 0))

    def test_short_words_are_marked_and_a_palatalized_sound_falls_back_to_the_plain_one(self):
        import tempfile
        from pathlib import Path

        from ..pronunciation import score_pronunciation

        vocabulary = ["<pad>", "ɲ", "ɛ", "t", "a", "k"]
        # "nie tak": the recognizer hears ɲ ɛ, then t a k.
        ids = [1, 0, 2, 0, 0, 3, 0, 4, 0, 5]
        frames = np.full((len(ids), len(vocabulary)), -10.0, dtype=np.float32)
        frames[np.arange(len(ids)), ids] = 0
        with tempfile.TemporaryDirectory() as folder:
            np.save(Path(folder) / "frames.npy", frames)
            (scored,) = score_pronunciation(
                ["nie tak"],
                [dict(duration_s=1.0)],
                [
                    dict(
                        status="ok",
                        words=[dict(word="nie", start=0.0, end=0.3), dict(word="tak", start=0.5, end=1.0)],
                    )
                ],
                [
                    dict(
                        status="ok",
                        log_probs=str(Path(folder) / "frames.npy"),
                        vocabulary=vocabulary,
                        blank=0,
                        model="m",
                        revision="r",
                    )
                ],
                [dict(words=[dict(word="nie", variants=["ɲʲ ɛ"]), dict(word="tak", variants=["t a k"])])],
            )
        short, long = scored.words
        self.assertEqual(short.reason, NOT_EVALUATED)
        self.assertIsNone(long.reason)
        self.assertEqual(long.expected, "t a k")


class IndependentDecisionTests(unittest.TestCase):
    def setUp(self):
        self.rule = rules.RuleTests()
        self.rule.setUp()

    def test_streaming_decisions_wait_for_reference_calibration(self):
        from ..criteria import DecisionNode

        checks = DecisionNode()("Hello", *[None] * 12, "clone", None, None)
        self.assertTrue(checks)
        self.assertTrue(all(c.failed is None for c in checks))

    def decision(self, **changes):
        return self.rule.decisions(**changes)

    def scores(self, overlap):
        return dict(
            pronunciation=asdict(
                PronunciationScore(
                    "ok", [PronunciationWord(0, "cat", score=-5, confidence=0.9, transcript_error=overlap)]
                )
            ),
            pronunciation_calibration=asdict(PronunciationCalibration(-2, 40)),
        )

    def test_acoustic_error_can_fail_with_perfect_transcript(self):
        checks = self.decision(**self.scores(False))
        self.assertFalse(checks["skipped_words"].failed)
        self.assertTrue(checks["mispronunciation"].failed)

    def test_asr_substitution_does_not_suppress_acoustic_score(self):
        checks = self.decision(wer=0.02, cer=0.01, **self.scores(True))
        self.assertTrue(checks["mispronunciation"].failed)

    def test_same_word_is_not_two_penalties(self):
        checks = self.decision(wer=0.2, cer=0.1, **self.scores(True))
        self.assertTrue(checks["skipped_words"].failed)
        self.assertEqual(checks["mispronunciation"].applicability, "not_applicable")
        self.assertIn("1 acoustic candidates", checks["mispronunciation"].basis)

    def test_disjoint_errors_keep_separate_penalties(self):
        checks = self.decision(wer=0.2, cer=0.1, **self.scores(False))
        self.assertTrue(checks["skipped_words"].failed)
        self.assertTrue(checks["mispronunciation"].failed)

    def test_unresolved_and_short_words_do_not_hide_the_scored_ones(self):
        def words(*words):
            return dict(
                pronunciation=asdict(PronunciationScore("ok", list(words))),
                pronunciation_calibration=asdict(PronunciationCalibration(-2, 40)),
            )

        good = [PronunciationWord(i, "word", score=-0.2, confidence=0.9) for i in range(2)]
        shared = PronunciationWord(2, "five", reason="Shared normalized-number timestamp")
        short = PronunciationWord(3, "the", reason=NOT_EVALUATED)
        check = self.decision(**words(*good, shared, short))["mispronunciation"]
        self.assertEqual((check.value, check.failed), (0, False))
        self.assertNotIn("no measured evidence", check.basis)
        # As many unresolved words as scored ones: nothing is measured, and the basis says so.
        check = self.decision(**words(good[0], shared))["mispronunciation"]
        self.assertEqual((check.value, check.failed), (None, False))
        self.assertIn("no measured evidence", check.basis)
        # A text of short words alone has no pronunciation to judge.
        check = self.decision(**words(short))["mispronunciation"]
        self.assertEqual((check.applicability, check.failed), ("not_applicable", None))

    def test_cer_alone_is_not_pronunciation(self):
        checks = self.decision(wer=0, cer=0.1)
        self.assertTrue(checks["skipped_words"].failed)
        self.assertFalse(checks["mispronunciation"].failed)

    def test_one_missing_transcript_measure_does_not_hide_known_failure(self):
        self.assertTrue(self.decision(wer=0.2, cer=None)["skipped_words"].failed)
        self.assertFalse(self.decision(wer=0, cer=None)["skipped_words"].failed)


if __name__ == "__main__":
    unittest.main()
