import copy
import statistics
import unittest

from examples.speech.benchmark.alignment import normalize_words, tokens
from examples.speech.benchmark.criteria import (
    Consensus,
    Features,
    RepeatScore,
    calibrate,
    consensus_contour,
    decide,
    repeat_similarity,
)
from examples.speech.benchmark.prosody import MarkedEnding, local_tempo_ratio


def reference(embedding):
    return dict(
        embedding=embedding,
        metrics=dict(
            wer=0.0,
            cer=0.0,
            phonemes_per_second=10.0,
            utmosv2=4.0,
            clipping_ratio=0.0,
        ),
        features=dict(pitch_range=4.0, spectral_ratio=-10.0, tempo_ratio=1.0),
        events=[dict(label="Laughter", score=0.01)],
    )


def reference_scored(mos, embedding):
    scored = reference(embedding)
    scored["metrics"]["utmosv2"] = mos
    return scored


class RuleTests(unittest.TestCase):
    def setUp(self):
        self.calibration = calibrate("voice", [reference([1.0, 0.0]), reference([0.8, 0.6])])
        self.features = Features(
            reference_words=20,
            word_count=20,
            repeated_fraction=0.0,
            tempo_ratio=1.0,
            pitch_range=4.0,
            marked_endings=[MarkedEnding("question", 3.0, -2.0, 0.0)],
        )
        self.metrics = dict(
            wer=0.0,
            cer=0.0,
            phoneme_count=20,
            phonemes_per_second=10.0,
            voice_similarity=0.9,
            utmosv2=4.0,
            clipping_ratio=0.0,
            audio_events=[dict(label="Laughter", score=0.01)],
            punctuation_events=[
                dict(kind="comma", duration_s=0.075, after="hello"),
                dict(kind="dot", duration_s=0.15, after="there"),
            ],
        )
        self.generated = dict(status="ok", duration_s=2.0)
        self.repeat = RepeatScore(0.9, 2, 2, 1.0, 1.0, 1.0)

    def decisions(self, **changes):
        metrics = {**self.metrics, **changes}
        return {
            c.name: c
            for c in decide(
                "Hello, there. Are you ready?",
                self.generated,
                metrics,
                self.features,
                self.calibration,
                self.repeat,
            )
        }

    def test_intonation_fails_a_flat_contour_and_one_foreign_to_the_text(self):
        melody = [3.0, 1.0, -1.0, 2.0, 0.0, -2.0, 1.0, -1.0, -3.0, 2.0, -2.0, -4.0]
        recording = reference([1.0, 0.0])
        recording["features"]["intonation_profile"] = melody
        calibration = calibrate("voice", [recording, reference([0.8, 0.6])])
        limit = next(v for v in calibration.limits if v.name == "intonation_ignored")
        self.assertAlmostEqual(limit.lower, 0.5 * statistics.pstdev(melody))
        # Eight models speak the melody, each a little off; fewer give no contour.
        models = [f"m{i}" for i in range(8)]
        takes = [[v + 0.1 * i for v in melody] for i in range(8)]
        self.assertIsNone(consensus_contour(models[:7], takes[:7]).contour)
        consensus = consensus_contour(models, takes)
        self.assertEqual(consensus.models, 8)
        text = "One two three, four five six. Are you ready?"

        def judged(profile, consensus=consensus, text=text):
            features = copy.copy(self.features)
            features.intonation_profile = profile
            checks = decide(
                text, self.generated, self.metrics, features, calibration, self.repeat, consensus=consensus
            )
            return next(c for c in checks if c.name == "intonation_ignored")

        self.assertIs(judged(melody).failed, False)
        self.assertGreater(judged(melody).value, 1.0)
        # A third of the melody's movement is flat.
        self.assertTrue(judged([v / 3 for v in melody]).failed)
        # The same movement in another order is another text's melody.
        self.assertTrue(judged(melody[::-1]).failed)
        # Without a contour of the models, the spread alone is judged.
        self.assertIs(judged(melody[::-1], Consensus(None, 1)).failed, False)
        # A position the take could not align is left out; too few leave nothing to measure.
        sparse = judged([None] * 2 + melody[2:])
        self.assertEqual((sparse.value, sparse.failed), (None, False))
        self.assertIn("no measured evidence", sparse.basis)
        # Under six words there is no melody to judge.
        short = judged(melody, text="Are you ready?")
        self.assertEqual((short.applicability, short.failed), ("not_applicable", None))

    def test_identity_fails_below_a_fixed_cosine_to_the_reference(self):
        limit = next(v for v in self.calibration.limits if v.name == "wrong_speaker")
        self.assertAlmostEqual(limit.lower, 0.45)
        self.assertTrue(self.decisions(voice_similarity=0.44)["wrong_speaker"].failed)
        self.assertFalse(self.decisions(voice_similarity=0.46)["wrong_speaker"].failed)

    def test_fixed_error_thresholds_and_loop_exclusion(self):
        self.assertTrue(self.decisions(wer=0.081)["skipped_words"].failed)
        self.assertFalse(self.decisions(wer=0.08)["skipped_words"].failed)
        self.assertTrue(self.decisions(cer=0.041)["skipped_words"].failed)
        self.assertFalse(self.decisions(cer=0.041)["mispronunciation"].failed)
        self.generated["duration_s"] = 5.0
        self.features.word_count = 60
        decisions = self.decisions(wer=1.2, cer=0.9)
        self.assertTrue(decisions["not_stopping"].failed)
        self.assertEqual(decisions["skipped_words"].applicability, "not_applicable")
        self.assertFalse(decisions["skipped_words"].failed)
        self.assertFalse(decisions["mispronunciation"].failed)

    def test_duration_alone_is_warning_and_does_not_hide_text_errors(self):
        self.generated["duration_s"] = 8.0
        checks = self.decisions(wer=0.1, cer=0.05)
        self.assertFalse(checks["not_stopping"].failed)
        self.assertTrue(checks["skipped_words"].failed)
        self.assertFalse(checks["mispronunciation"].failed)
        self.assertEqual(checks["skipped_words"].applicability, "applicable")

    def test_duration_allows_reference_boundary_and_punctuation_pauses(self):
        self.calibration.baseline.boundary_s = 0.4
        self.calibration.baseline.comma_pause_s = 0.15
        self.calibration.baseline.dot_pause_s = 0.3
        self.calibration.baseline.unmarked_gap_s = 0.01
        self.generated["duration_s"] = 1.2
        checks = self.decisions(phoneme_count=5)
        self.assertFalse(checks["not_stopping"].failed)
        self.assertLess(checks["not_stopping"].value, 2.0)

    def test_pace_and_every_punctuation_boundary(self):
        self.features.tempo_ratio = 1.76
        pace = self.decisions()["tempo_changes"]
        self.assertTrue(pace.failed)
        self.assertEqual(pace.value, 1.76)
        self.assertFalse(self.decisions()["punctuation_ignored"].failed)
        self.metrics["punctuation_events"][0]["duration_s"] = 0.074
        self.assertTrue(self.decisions()["punctuation_ignored"].failed)
        self.metrics["punctuation_events"][0]["duration_s"] = 0.075
        self.metrics["punctuation_events"][1]["duration_s"] = 0.149
        self.assertTrue(self.decisions()["punctuation_ignored"].failed)

    def test_clarity_mixes_a_floor_with_a_margin_under_the_reference(self):
        # The reference scores 4.0: its margin of 0.4 is capped at 2.7.
        self.assertFalse(self.decisions(utmosv2=3.5)["bad_quality"].failed)
        self.assertFalse(self.decisions(utmosv2=2.7)["bad_quality"].failed)
        self.assertTrue(self.decisions(utmosv2=2.69)["bad_quality"].failed)
        # A reference at 2.6 allows 2.2; one at 2.2 still fails a take under the floor of 2.0.
        for reference_mos, passes, fails in ((2.6, 2.2, 2.19), (2.2, 2.0, 1.99)):
            limit = calibrate(
                "voice",
                [reference_scored(reference_mos, [1.0, 0.0]), reference_scored(reference_mos, [0.8, 0.6])],
            )
            lower = next(v for v in limit.limits if v.name == "bad_quality").lower
            self.assertLessEqual(lower, passes)
            self.assertGreater(lower, fails)

    def test_vocalization_is_audio_event_evidence(self):
        self.assertFalse(self.decisions()["hallucinated_vocalizations"].failed)
        self.assertTrue(
            self.decisions(audio_events=[dict(label="Laughter", score=0.5)])[
                "hallucinated_vocalizations"
            ].failed
        )

    def test_consistency_checks_identity_rate_local_timing_and_intonation(self):
        self.assertFalse(self.decisions()["inconsistent_generations"].failed)
        for key, value in [
            ("minimum_similarity", 0.66),
            ("rate_ratio", 1.3),
            ("intonation_rms", 4.3),
            ("local_rate_ratio", 1.6),
        ]:
            original = copy.deepcopy(self.repeat)
            setattr(self.repeat, key, value)
            check = self.decisions()["inconsistent_generations"]
            self.assertTrue(check.failed, key)
            self.assertGreater(check.value, 1, key)
            self.repeat = original
        raw = repeat_similarity(
            [[1.0, 0.0], [1.0, 0.0]], [10, 10], [[-3, 3], [3, -3]], [[0.2] * 8, [0.2] * 8]
        )
        self.assertEqual(raw.minimum_similarity, 1.0)
        self.assertAlmostEqual(raw.intonation_rms, 6.0)

    def test_a_check_that_does_not_apply_to_the_text_has_no_verdict(self):
        self.features.reference_words = 1
        checks = {
            c.name: c
            for c in decide(
                "Thanks", self.generated, self.metrics, self.features, self.calibration, self.repeat
            )
        }
        # One word: no question or exclamation, no comma or period, too few words for a tempo.
        for name in ("question_exclamation_ignored", "punctuation_ignored", "tempo_changes"):
            self.assertEqual(
                (checks[name].applicability, checks[name].failed), ("not_applicable", None), name
            )
            self.assertIn("does not apply to this text", checks[name].basis)
        # A check that applies and found nothing passes.
        self.assertIs(checks["bad_quality"].failed, False)

    def test_a_voice_without_reference_recordings_is_judged_against_its_language(self):
        from dataclasses import asdict

        from examples.speech.benchmark.criteria import DecisionNode

        # A voice's limits come from its first recording, a language's from all of them.
        recordings = [reference_scored(mos, [1.0, 0.0]) for mos in (4.0, 3.0, 2.8)]
        quality = {
            pooled: next(
                v.lower for v in calibrate("en", recordings, pooled).limits if v.name == "bad_quality"
            )
            for pooled in (False, True)
        }
        self.assertAlmostEqual(quality[False], 2.7)
        self.assertAlmostEqual(quality[True], 2.6)
        language = calibrate("en", recordings, True)
        scores = dict(
            pronunciation=dict(status="ok", words=[]), pronunciation_calibration=dict(lower=-2, words=40)
        )

        def judged(calibration, mode):
            row = dict(status="ok")
            return {
                c.name: c
                for c in DecisionNode()(
                    "Hello, there. Are you ready?",
                    self.generated,
                    self.features,
                    row,
                    {**self.metrics, **row},
                    dict(row, voice_similarity=0.9 if mode == "clone" else None),
                    dict(row, utmosv2=2.65),
                    calibration,
                    self.repeat,
                    row,
                    row,
                    scores["pronunciation"],
                    scores["pronunciation_calibration"],
                    mode,
                    asdict(language),
                    Consensus(None, 1),
                )
            }

        own = judged(asdict(self.calibration), "clone")
        self.assertTrue(own["bad_quality"].failed)
        self.assertNotIn("language baseline", own["bad_quality"].basis)
        fallback = judged(None, "built-in")
        self.assertFalse(fallback["bad_quality"].failed)
        self.assertIn("language baseline", fallback["bad_quality"].basis)
        self.assertEqual(
            (fallback["wrong_speaker"].applicability, fallback["wrong_speaker"].failed),
            ("not_applicable", None),
        )
        self.assertIn("built-in voice", fallback["wrong_speaker"].basis)
        self.assertEqual(fallback["inconsistent_generations"].applicability, "applicable")
        self.assertFalse(fallback["inconsistent_generations"].failed)
        # A cloned voice without recordings of its own is still compared with its reference.
        self.assertEqual(judged(None, "clone")["wrong_speaker"].applicability, "applicable")

    def test_speed_flags_above_eighteen_phonemes_per_second(self):
        self.assertFalse(self.decisions(phonemes_per_second=18.0)["bad_speed"].failed)
        self.assertTrue(self.decisions(phonemes_per_second=18.01)["bad_speed"].failed)
        self.assertFalse(self.decisions(phonemes_per_second=10.0)["bad_speed"].failed)
        self.assertTrue(self.decisions(phonemes_per_second=9.99)["bad_speed"].failed)

    def test_exclamation_failure_requires_both_alternative_cues(self):
        for pitch, energy, failed in [
            (None, 0.0, False),
            (0.2, None, False),
            (3.0, None, False),
            (None, 3.0, False),
            (0.2, 0.0, True),
        ]:
            self.features.marked_endings = [MarkedEnding("exclamation", pitch, None, energy)]
            self.assertIs(self.decisions()["question_exclamation_ignored"].failed, failed)

    def test_marked_ending_rules_allow_falling_questions_and_energy_exclamations(self):
        self.assertFalse(self.decisions()["question_exclamation_ignored"].failed)
        self.features.marked_endings = [MarkedEnding("question", 0.3, 0.0, 0.0)]
        self.assertTrue(self.decisions()["question_exclamation_ignored"].failed)
        self.features.marked_endings = [MarkedEnding("exclamation", 0.2, 0.0, 3.0)]
        self.assertFalse(self.decisions()["question_exclamation_ignored"].failed)
        self.features.marked_endings[0].energy_delta = 0.1
        self.assertTrue(self.decisions()["question_exclamation_ignored"].failed)
        self.features.marked_endings = [MarkedEnding("unaligned", None, None, None)]
        self.assertFalse(self.decisions()["question_exclamation_ignored"].failed)

    def test_tempo_uses_parakeet_word_times_and_excludes_pauses(self):
        words = [dict(word="hello", start=i * 2.0, end=i * 2.0 + 0.25) for i in range(8)]
        self.assertAlmostEqual(local_tempo_ratio(words), 1.0)


class NormalizationTests(unittest.TestCase):
    def check(self, language, reference_text, asr):
        words = [dict(word=w, start=i * 0.25, end=(i + 1) * 0.25) for i, w in enumerate(asr.split())]
        actual = normalize_words(words, reference_text, language)
        self.assertEqual([w["word"] for w in actual], tokens(reference_text))

    def test_polish_currency(self):
        self.check(
            "pl",
            "Na rachunku pozostało sto dwadzieścia trzy euro i czterdzieści pięć centów.",
            "Na rachunku pozostało 123,45 euro.",
        )

    def test_english_currency(self):
        self.check(
            "en",
            "The balance is one hundred twenty three euros and forty five cents.",
            "The balance is 123.45 euros.",
        )

    def test_numbers_and_polish_date(self):
        self.check("pl", "siedemset dwadzieścia pięć", "725")
        self.check("en", "seven hundred twenty five", "725")
        self.check(
            "pl",
            "drugiego listopada dwa tysiące dwudziestego szóstego roku o ósmej zero pięć",
            "2 listopada 2026 roku o 08:05",
        )
        self.check("en", "November second twenty twenty six at eight oh five", "November 2nd 2026 at 08:05")

    def test_integer_currency_does_not_invent_zero_cents(self):
        self.check(
            "en", "one hundred twenty three euros and forty five cents", "123 euros and forty five cents"
        )
        self.check(
            "pl",
            "sto dwadzieścia trzy złote i czterdzieści pięć groszy",
            "123 złotych i czterdzieści pięć groszy",
        )

    def differs(self, language, reference_text, asr):
        words = [dict(word=w, start=i * 0.25, end=(i + 1) * 0.25) for i, w in enumerate(asr.split())]
        actual = normalize_words(words, reference_text, language)
        self.assertNotEqual([w["word"] for w in actual], tokens(reference_text), asr)

    def test_incorrect_numeric_value_stays_incorrect(self):
        self.differs("pl", "siedemset dwadzieścia pięć", "724")

    def test_times_as_parakeet_writes_them(self):
        for heard in ("8.05.", "805.", "8:05.", "eight 05."):
            self.check(
                "en", "November second, twenty twenty six, at eight oh five.", f"November 2, 2026, at {heard}"
            )
        for heard in ("8.05.", "805.", "8:05.", "ósmej05.", "ósmej.05,", "ósmej 05"):
            self.check("pl", "szóstego roku o ósmej zero pięć.", f"szóstego roku o {heard}")
        self.check("en", "The rate is eight point zero five percent.", "The rate is 8.05 percent.")

    def test_spaced_thousands_are_one_number_when_the_reference_reads_them_so(self):
        self.check("pl", "to osiem tysięcy czterysta sześćdziesiąt dwa.", "to 8 462.")
        self.check("pl", "pokój osiem, numer czterysta sześćdziesiąt dwa", "pokój 8 numer 462")
        self.check("pl", "osiem czterysta sześćdziesiąt dwa", "8 462")

    def test_polish_v_is_w(self):
        self.check("pl", "sześćdziesiąt dwa", "sześćdziesiąt dva.")

    def test_wrong_or_incomplete_numbers_stay_incorrect(self):
        self.differs("en", "at eight oh five", "at 8.15")
        self.differs("en", "at eight oh five", "at eight hundred five")
        self.differs("pl", "roku o ósmej zero pięć", "roku o ósme.05")
        self.differs("pl", "roku o ósmej zero pięć", "roku 8.05")
        self.differs("pl", "to osiem tysięcy czterysta sześćdziesiąt dwa", "to 8 463")
        self.differs("pl", "to osiem tysięcy czterysta sześćdziesiąt dwa", "to 8 tysięcz2")
        self.differs(
            "pl", "to osiem tysięcy czterysta sześćdziesiąt dwa", "to osiem czterysta sześćdziesiąt dwa"
        )


class AlignedProsodyTests(unittest.TestCase):
    def test_flat_and_moving_question_endings(self):
        import numpy as np

        from examples.speech.benchmark.prosody import aligned_prosody

        rate = 16000
        audio = (0.1 * np.sin(2 * np.pi * 200 * np.arange(3 * rate) / rate)).astype(np.float32)
        words = [
            dict(word=w, start=a, end=b)
            for w, a, b in [("hello", 1.0, 1.4), ("are", 1.5, 1.8), ("you", 2.0, 2.4), ("ready", 2.5, 2.9)]
        ]
        flat = np.full(300, 200.0)
        flat[:100] = 800.0  # Unaligned sound must not influence the speech pitch baseline.
        endings, profile, durations = aligned_prosody("Hello, are you ready?", words, flat, 0.01, audio, rate)
        self.assertEqual(endings[0].pitch_range, 0.0)
        self.assertTrue(all(v is None or abs(v) < 1e-6 for v in profile))
        self.assertEqual(len(durations), 4)
        falling = flat.copy()
        falling[250:290] = np.linspace(300, 150, 40)
        endings, _, _ = aligned_prosody("Hello, are you ready?", words, falling, 0.01, audio, rate)
        self.assertGreater(endings[0].pitch_range, 5.0)
        self.assertLess(endings[0].pitch_slope, 0.0)

    def test_exclamation_detects_local_energy_emphasis(self):
        import numpy as np

        from examples.speech.benchmark.prosody import aligned_prosody

        rate = 16000
        audio = (0.1 * np.sin(2 * np.pi * 200 * np.arange(3 * rate) / rate)).astype(np.float32)
        audio[round(2.5 * rate) :] *= 4
        words = [
            dict(word=w, start=a, end=b)
            for w, a, b in [
                ("please", 1.0, 1.4),
                ("wait", 1.5, 1.8),
                ("right", 2.0, 2.4),
                ("there", 2.5, 2.9),
            ]
        ]
        endings, _, _ = aligned_prosody("Please wait right there!", words, [200.0] * 300, 0.01, audio, rate)
        self.assertGreater(endings[0].energy_delta, 10.0)
        self.assertEqual(endings[0].pitch_range, 0.0)


class SharedAlignmentTests(unittest.TestCase):
    def test_expanded_tokens_do_not_invent_per_word_timing_or_pitch(self):
        import numpy as np

        from examples.speech.benchmark.prosody import aligned_prosody

        words = [
            dict(word=w, start=a, end=b)
            for w, a, b in [
                ("say", 0.0, 0.2),
                ("one", 0.3, 1.3),
                ("hundred", 0.3, 1.3),
                ("twenty", 0.3, 1.3),
                ("three", 0.3, 1.3),
                ("now", 1.4, 1.8),
            ]
        ]
        audio = np.sin(2 * np.pi * 200 * np.arange(32000) / 16000).astype(np.float32)
        _, profile, durations = aligned_prosody(
            "Say one hundred twenty three now.", words, [200.0] * 200, 0.01, audio, 16000
        )
        self.assertEqual(durations[1:5], [None] * 4)
        self.assertEqual(profile[2:10], [None] * 8)
        self.assertAlmostEqual(durations[0], 0.2)

    def test_word_timings_and_energy_do_not_require_f0(self):
        import numpy as np

        from examples.speech.benchmark.prosody import aligned_prosody

        audio = (0.1 * np.sin(2 * np.pi * 200 * np.arange(48000) / 16000)).astype(np.float32)
        audio[40000:] *= 4
        words = [
            dict(word=w, start=a, end=b)
            for w, a, b in [
                ("please", 1.0, 1.4),
                ("wait", 1.5, 1.8),
                ("right", 2.0, 2.4),
                ("there", 2.5, 2.9),
            ]
        ]
        endings, profile, durations = aligned_prosody(
            "Please wait right there!", words, [], 0.01, audio, 16000
        )
        self.assertTrue(all(v is not None for v in durations))
        self.assertTrue(all(v is None for v in profile))
        self.assertGreater(endings[0].energy_delta, 10.0)


class NisqaTests(unittest.TestCase):
    def test_a_clip_shorter_than_one_segment_has_no_score_and_the_others_keep_theirs(self):
        import tempfile
        from pathlib import Path

        import numpy as np
        import soundfile as sf
        import torch

        from examples.speech.benchmark.models import PredictNisqa

        node = PredictNisqa({})
        node.device = "cpu"
        # The published NISQA v2 settings, which the checkpoint carries as `args`.
        node.args = dict(
            ms_sr=48000,
            ms_fmax=20000,
            ms_n_fft=4096,
            ms_hop_length=0.01,
            ms_win_length=0.02,
            ms_n_mels=48,
            ms_seg_length=15,
            ms_seg_hop_length=4,
            ms_max_segments=1300,
            ms_channel=None,
        )
        node.model = lambda x, lengths: torch.arange(5.0).repeat(len(lengths), 1)
        with tempfile.TemporaryDirectory() as directory:
            takes = []
            for name, seconds in (("short", 0.08), ("long", 1.0), ("failed", 0.0)):
                path = Path(directory, name + ".wav")
                sf.write(path, 0.1 * np.sin(np.arange(int(48000 * seconds)) / 20), 48000)
                takes.append(dict(status="error" if name == "failed" else "ok", audio=path))
            short, long, failed = node(takes)
        self.assertEqual((short.status, short.mos, failed.status), ("skipped", None, "skipped"))
        self.assertEqual((long.status, long.mos, long.loudness), ("ok", 0.0, 4.0))
