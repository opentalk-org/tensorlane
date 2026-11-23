import json
import tempfile
import unittest
import zlib
from pathlib import Path

import numpy as np
import soundfile as sf

from examples.speech.benchmark import failure_models, failures
from examples.speech.benchmark.failure_artifacts import clipping_values, glitches, sibilance, sibilant_values
from examples.speech.benchmark.failure_prosody import (
    emotion_values,
    k_power,
    k_weighted,
    loudness_step,
    question_rise,
    semitones,
)
from examples.speech.benchmark.failure_timing import energy, mark_kind, timing_values
from examples.speech.benchmark.failure_voice import (
    breaths,
    energy_db,
    style_distance,
    voice_change,
    voice_drift,
)
from examples.speech.benchmark.failure_words import (
    ACCENT_SWAPS,
    accent_swaps,
    align,
    events,
    no_speech_spans,
    word_values,
)
from examples.speech.benchmark.failures import (
    FAILURES,
    FEATURES,
    PAGES,
    PUNCTUATION,
    Detections,
    FailureCalibration,
    FailureWeights,
    ValueWeight,
    calibrate,
    judgeable,
    loudness,
    reason_failures,
    score,
    speech_windows,
)
from examples.speech.benchmark.rating.thresholds import PAGE_ORDER, cut, pick
from examples.speech.benchmark.ratings import check_vote_rows, rating_rows, store_check_votes, store_ratings

RATE = 16000
HOP = 512 / RATE


def tone(seconds, amplitude=0.3, frequency=180.0):
    t = np.arange(int(seconds * RATE)) / RATE
    return (amplitude * np.sin(2 * np.pi * frequency * t)).astype(np.float32)


def steps(samples):
    return -(-len(samples) // 512)


def noise(seconds, level, seed=0):
    return np.random.default_rng(seed).normal(0, level, int(seconds * RATE)).astype(np.float32)


def heard(*spans):
    return [dict(word=w, start=a, end=b) for w, a, b in spans]


class SignalTests(unittest.TestCase):
    def test_pauses_are_measured_at_each_kind_of_mark_from_the_energy(self):
        """Words as tones in faint hiss; the ASR's timestamps touch across the comma, the energy
        hears 0.1 s of quiet there."""
        parts, words, at = [noise(0.3, 1e-4)], [], 0.3
        for word, length, pause in (
            ("one", 0.3, 0.1),
            ("two", 0.3, 0.4),
            ("three", 0.3, 0.05),
            ("four", 0.3, 0.6),
        ):
            words.append((word, at, at + length))
            parts += [tone(length), noise(pause, 1e-4, seed=len(parts))]
            at += length + pause
        words.append(("five", at, at + 0.3))
        parts += [tone(0.3), noise(0.3, 1e-4, seed=9)]
        samples = np.concatenate(parts)
        stamps = heard(*words)
        stamps[0]["end"] = stamps[1]["start"]
        values = timing_values(
            energy(samples), "One, two. Three four… five", "en", stamps, len(samples) / RATE
        )
        self.assertAlmostEqual(values["comma_pause_s"], 0.1, delta=0.02)
        self.assertAlmostEqual(values["period_pause_s"], 0.4, delta=0.02)
        self.assertAlmostEqual(values["ellipsis_pause_s"], 0.6, delta=0.02)
        self.assertEqual(values["comma_pause_long_s"], values["comma_pause_s"])  # one comma
        self.assertAlmostEqual(values["lead_to_words_s"], 0.3, delta=0.02)
        self.assertAlmostEqual(values["unmarked_pause_s"], 0.05, delta=0.02)
        self.assertLess(values["odd_pause_s"], 0.1)  # every pause is within what its mark allows

    def test_question_exclamation_and_colon_marks_are_their_own_kinds(self):
        kinds = [mark_kind(m) for m in (", ", "; ", " — ", ": “", ". ", "? ", "! ", '?" ', "... ", "…")]
        self.assertEqual(
            kinds,
            ["comma", "comma", "comma", "colon", "period", "question", "exclamation", "question"]
            + ["ellipsis", "ellipsis"],
        )

    def test_clipping_is_the_share_of_samples_at_the_peak_in_the_worst_second(self):
        """Speech-like (Gaussian) samples: hard clipping at full scale or below it puts samples on
        flat tops; soft clipping (tanh) piles them up under the peak."""
        x = np.random.default_rng(0).normal(0.0, 0.1, 3 * RATE).astype(np.float32)
        clean = clipping_values(x, RATE)
        self.assertEqual(clean["clipped_share_1s"], 0.0)
        self.assertLess(clean["near_peak_share_1s"], 4e-3)
        word = x.copy()
        word[RATE : RATE + RATE // 2] *= 8.0
        hard = clipping_values(np.clip(word, -1.0, 1.0), RATE)
        self.assertGreater(hard["clipped_share_1s"], 1e-3)  # one loud word, though the take's share is small
        self.assertGreater(clipping_values(np.clip(x, -0.2, 0.2), RATE)["clipped_share_1s"], 1e-3)
        self.assertGreater(clipping_values(np.tanh(6 * x), RATE)["near_peak_share_1s"], 4e-3)

    def test_a_lisp_is_sibilance_lower_than_the_voices_own_and_a_muffled_take_is_not(self):
        rng = np.random.default_rng(1)

        def band(seconds, low, high):
            spectrum = np.fft.rfft(rng.normal(0.0, 1.0, int(seconds * RATE)))
            hz = np.fft.rfftfreq(int(seconds * RATE), 1 / RATE)
            spectrum[(hz < low) | (hz > high)] = 0
            x = np.fft.irfft(spectrum, int(seconds * RATE))
            return 0.05 * x / x.std()

        def vowel(seconds):
            pulses = np.zeros(int(seconds * RATE))
            pulses[:: RATE // 150] = 1.0
            out, y = np.zeros_like(pulses), 0.0
            for i, v in enumerate(pulses):
                y = 0.9 * y + v
                out[i] = y
            return 0.1 * out / out.std()

        def voice(low, high):
            return np.concatenate([part for _ in range(8) for part in (vowel(0.15), band(0.1, low, high))])

        reference = sibilance(voice(4000, 7800))
        same = sibilant_values(sibilance(voice(4000, 7800)), reference)
        self.assertGreater(same["sibilant_shift_specific"], -0.1)
        lisp = sibilant_values(sibilance(voice(2500, 4500)), reference)
        self.assertLess(lisp["sibilant_shift_specific"], -0.3)
        spectrum = np.fft.rfft(voice(4000, 7800))
        spectrum[np.fft.rfftfreq(2 * len(spectrum) - 2, 1 / RATE) > 3500] = 0
        muffled = sibilant_values(sibilance(np.fft.irfft(spectrum)), reference)
        self.assertIsNone(muffled["sibilant_shift_specific"])

    def test_only_words_heard_as_written_over_enough_speech_can_be_judged(self):
        three = heard(("a", 0.0, 0.5), ("b", 0.5, 1.0), ("c", 1.0, 1.5))
        self.assertTrue(judgeable(dict(wer=0.1), three, 2.0, 3, 1.5))
        self.assertFalse(judgeable(dict(wer=0.1), three[:1], 2.0, 3))  # one word cannot tell an accent
        self.assertFalse(judgeable(dict(wer=0.8), three, 2.0, 3))  # garbled
        self.assertFalse(judgeable(dict(wer=0.1), three, 1.0, 3, 1.5))
        self.assertGreater(style_distance(dict(style_range_change=1.22, style_energy_change=None), 6), 1.0)

    def test_a_voice_that_changes_differs_from_itself_and_a_steady_bad_copy_does_not(self):
        rng = np.random.default_rng(2)
        one, other = rng.normal(size=16), rng.normal(size=16)

        def windows(*voices):
            return [v + 0.3 * rng.normal(size=16) for v in voices]

        steady = windows(*[one] * 10)
        self.assertLess(voice_change(steady, 1.5, 0.75)[0], 0.25)
        switched, at, _ = voice_change(windows(*[one] * 6, *[other] * 6), 1.5, 0.75)
        self.assertGreater(switched, 0.25)
        self.assertAlmostEqual(at, 6 * 0.75, delta=0.75)
        turning = windows(*[one] * 4, *[(one + other) / 2] * 4, *[other] * 4)
        self.assertGreater(voice_drift(turning, 1.5, 0.75)[0], voice_change(turning, 1.5, 0.75)[0])
        self.assertIsNone(voice_change(windows(one, one), 1.5, 0.75))  # too little speech to tell

    def test_a_dropped_buffer_is_a_glitch_and_a_steady_voice_is_not(self):
        audio = tone(2.0, 0.3)
        speech, words = np.ones(200), heard(("a", 0.0, 2.0))
        self.assertEqual(glitches(audio, speech, 0.01, words)[0]["glitch_events"], 0.0)
        holed = audio.copy()
        holed[RATE : RATE + 320] = 0.0
        values, spans = glitches(holed, speech, 0.01, words)
        self.assertEqual(values["dropouts"], 1.0)
        self.assertAlmostEqual(spans[0]["start"], 1.0, delta=0.005)

    def test_words_heard_against_the_text(self):
        """One word missing, one repeated, a filler, and VAD speech the ASR did not hear."""
        text = "please hold while I check your claim"
        stamps = heard(
            *[
                (w, 0.3 * i, 0.3 * i + 0.25)
                for i, w in enumerate("please hold uh while while i check your".split())
            ]
        )
        samples = tone(3.5)
        vad = dict(status="ok", hop_s=0.01, speech=[1.0] * 350)
        values = word_values(text, stamps, vad, samples, None, 1.0)
        self.assertEqual(values["missing_word_count"], 1.0)
        self.assertEqual(values["repeated_word_count"], 1.0)
        self.assertGreater(values["filler_s"], 0.2)
        self.assertGreater(values["extra_speech_s"], 0.5)  # 1 s of voiced speech after the last word
        empty = word_values(text, [], vad, samples, None, 1.0)
        self.assertNotIn("missing_word_count", empty)  # the ASR failed: the words cannot be judged

    def test_a_repeat_is_its_second_copy_and_more_heard_words_are_extra(self):
        def at(words):
            return heard(*[(w, 0.5 * i, 0.5 * i + 0.4) for i, w in enumerate(words.split())])

        vad = dict(status="ok", hop_s=0.01, speech=[1.0] * 500)
        samples = tone(5.0)
        repeat = [
            e
            for e in events(
                "thank you for waiting", at("thank you for waiting thank you for waiting"), vad, samples
            )
            if e["kind"] == "repeat"
        ]
        self.assertTrue(repeat and min(e["start"] for e in repeat) >= 2.0)
        values = word_values(
            "please wait now", at("please prussian in segan said now"), vad, samples, None, 1.0
        )
        self.assertGreater(values["extra_speech_s"], 1.0)  # 4 words heard for 1: whole extra words
        misspelt, said = align("ile tysięcy złotych dwa", at("ile tysięcz"))
        self.assertEqual(
            [(w["kind"], w["expected"]) for w in misspelt], [("match", "ile"), ("sub", "tysięcy")]
        )
        self.assertEqual([w["missing"] for w in said], [False, False, True, True])

    def test_an_accent_is_the_excess_of_foreign_sound_swaps(self):
        """ "czekać" heard with English "ch" for "ć" and "e" for "ɛ" swaps both listed phones; heard as
        written it swaps none. The excess is over the native share of each phone."""

        def word(heard):
            return dict(expected="tʃ ɛ k a tɕ", detected=heard)

        native = ACCENT_SWAPS["pl"]["ɛ"][1] + ACCENT_SWAPS["pl"]["tɕ"][1]
        self.assertAlmostEqual(accent_swaps([word("tʃ e k a tʃ")], "pl")[0], 2 - native)
        self.assertAlmostEqual(accent_swaps([word("tʃ ɛ k a tɕ")], "pl")[0], -native)
        self.assertEqual(accent_swaps([word("tʃ ɛ k a tɕ")], "pl")[1], 2.0)
        self.assertIsNone(accent_swaps([word("tʃ ɛ k a tɕ")], "en"))

    def test_no_speech_spans_only_on_a_silent_take(self):
        silent, vad = np.zeros(RATE), dict(status="ok", hop_s=0.01, speech=[0.0] * 100)
        self.assertEqual(no_speech_spans(silent, vad), [dict(start=0.0, end=1.0, note="no speech")])
        speech = dict(status="ok", hop_s=0.01, speech=[0.0] * 30 + [1.0] * 70)
        self.assertEqual(no_speech_spans(tone(1.0), speech), [])

    def test_breaths_between_phrases(self):
        rng = np.random.default_rng(0)
        breath = (rng.normal(0, 0.01, int(0.4 * RATE)) * np.hanning(int(0.4 * RATE))).astype(np.float32)
        from scipy.signal import butter, sosfilt

        breath = sosfilt(butter(2, [500, 3000], "bandpass", fs=RATE, output="sos"), breath).astype(np.float32)
        audio = np.concatenate([tone(1.0), noise(0.1, 1e-5), breath, noise(0.1, 1e-5), tone(1.0)])
        level_db = energy_db(audio)
        voiced = level_db > -30
        found = breaths(audio, level_db, voiced, heard(("a", 0.0, 1.0), ("b", 1.6, 2.6)))
        self.assertEqual(len(found), 1)
        self.assertAlmostEqual(found[0][0], 1.15, delta=0.1)

    def test_loudness_step_finds_a_level_change(self):
        audio = np.concatenate([tone(3.0, 0.1, 1000.0), tone(3.0, 0.2, 1000.0)])
        voiced = np.ones(600, bool)
        self.assertAlmostEqual(loudness_step(k_power(k_weighted(audio)), voiced, 0.01), 6.0, delta=1.0)
        steady = tone(6.0, 0.1, 1000.0)
        self.assertLess(loudness_step(k_power(k_weighted(steady)), voiced, 0.01), 0.2)

    def test_a_question_rises_on_its_last_word(self):
        hop, words = 0.0125, heard(("are", 0.0, 0.4), ("you", 0.4, 0.8), ("there", 0.8, 1.2))
        flat = [150.0] * 96
        rising = [150.0] * 64 + [150.0 * 2 ** (k / 32 * 4 / 12) for k in range(32)]
        rise = question_rise("Are you there?", words, semitones(rising, hop, words), hop)
        self.assertGreater(rise, 2.0)
        self.assertAlmostEqual(question_rise("Are you there?", words, semitones(flat, hop, words), hop), 0.0)

    def test_an_exclamation_takes_the_arousal_of_its_own_sentence(self):
        words = heard(("wait", 0.0, 0.5), ("now", 0.5, 1.0), ("thank", 1.5, 2.0), ("you", 2.0, 2.5))
        windows = [
            failure_models.Emotion(t, 0.2 if t < 1.0 else 0.9, 0.5, 0.5) for t in (0.0, 0.5, 1.0, 1.5, 2.0)
        ]
        take = failure_models.EmotionDimensions("ok", 0.6, 0.5, 0.5, windows)
        reference = failure_models.EmotionDimensions("ok", 0.3, 0.5, 0.5, [])
        values = emotion_values("Wait now! Thank you.", words, take, reference)
        self.assertEqual(values["exclamation_arousal"], 0.2)
        self.assertAlmostEqual(values["arousal_change"], 0.3)
        self.assertNotIn("exclamation_arousal", emotion_values("Thank you.", words, take, None))
        self.assertNotIn("emotion_change", emotion_values("Thank you.", words, take, None))

    def test_loudness_follows_the_level(self):
        speech = np.ones(int(4.0 / HOP) + 1, bool)
        quiet, _ = loudness(tone(4.0, 0.05, 1000.0), speech, HOP)
        loud, spread = loudness(tone(4.0, 0.1, 1000.0), speech, HOP)
        self.assertAlmostEqual(loud - quiet, 6.02, delta=0.05)
        self.assertAlmostEqual(spread, 0.0, delta=0.1)

    def test_silence_counts_in_neither_loudness_nor_voice_windows(self):
        """A take whose last 3 s are quiet hiss: its loudness is that of its speech, and only the voice
        windows over speech remain."""
        rng = np.random.default_rng(0)
        audio = np.concatenate([tone(3.0, 0.1, 1000.0), rng.normal(0, 3e-3, 3 * RATE).astype(np.float32)])
        speech = np.zeros(steps(audio), bool)
        speech[: int(3.0 / HOP)] = True
        level, _ = loudness(audio, speech, HOP)
        self.assertAlmostEqual(
            level, loudness(tone(3.0, 0.1, 1000.0), np.ones(steps(tone(3.0)), bool), HOP)[0], delta=0.1
        )
        vad = dict(status="ok", hop_s=HOP, speech=speech.astype(float).tolist())
        windows = [dict(start_s=s, embedding=[1.0, 0.0]) for s in (0.0, 1.5, 3.0)]
        self.assertEqual([w["start_s"] for w in speech_windows(windows, vad)], [0.0])


class ScoreTests(unittest.TestCase):
    def test_rules_score_physical_values_and_short_takes_get_no_score(self):
        calibration = FailureCalibration(
            failures=[
                FailureWeights(name, 0.0, [ValueWeight(v, sign, 1.0) for v, sign in spec["values"]], False)
                for name, spec in FAILURES.items()
            ],
            report=[],
            reasons=[],
            regularization=0.0,
            valid_models=[],
        )
        zero, one = [0.0] * len(FEATURES), [1.0] * len(FEATURES)
        takes = [
            Detections(clipped_share_1s=0.0, spoken_s=2.0, lead_to_words_s=2.0, accent_swap_rate=0.0),
            Detections(
                clipped_share_1s=0.01,
                spoken_s=2.0,
                lead_to_words_s=0.1,
                accent_swap_rate=0.0,
                end_missing_words=2.0,
            ),
            Detections(clipped_share_1s=0.0, spoken_s=0.0, accent_swap_rate=0.0, end_level_db=-40.0),
        ]
        texts = ["Thanks!", "Please hold while I check your claim.", "Please hold while I check your claim."]
        quiet, clipped, silent = score(takes, ["ok"] * 3, texts, [zero] * 3, [one] * 3, [calibration] * 3)
        self.assertLess(quiet.clipping, 0.05)
        self.assertGreater(clipped.clipping, 0.99)
        self.assertGreater(quiet.lead_silence, 0.99)
        self.assertLess(clipped.lead_silence, 0.01)
        self.assertIsNone(quiet.different_accent)
        self.assertIsNotNone(clipped.different_accent)
        self.assertIsNone(silent.different_accent)
        self.assertGreater(silent.no_speech, 0.99)
        self.assertGreater(clipped.cut_off, 0.99)  # either rule of cut_off decides
        self.assertLess(silent.cut_off, 0.01)


class ReasonTests(unittest.TestCase):
    def test_a_reason_stands_for_every_failure_it_covered_on_its_page(self):
        self.assertEqual(reason_failures("Artifacts", 0), ("metallic", "glitch", "clipping", "breathing"))
        self.assertEqual(reason_failures("Noisy", 0), ("noise", "echo", "different_room"))
        self.assertEqual(reason_failures("Noisy", 3), ("noise",))
        self.assertEqual(reason_failures("Robotic", 2), ("metallic",))
        self.assertEqual(reason_failures("Ignores punctuation", 2), PUNCTUATION)
        self.assertEqual(len(PAGES[3]), len(FAILURES))
        for spec in FAILURES.values():
            for name, _ in spec["values"]:
                self.assertIn(name, FEATURES)

    def test_votes_carry_their_page_note_and_voice(self):
        with tempfile.TemporaryDirectory() as directory:
            state, journal = Path(directory) / "shared.json", Path(directory) / "journal.jsonl"
            take = "m+en:x:neutral+voice1+0"
            state.write_text(
                json.dumps(
                    dict(
                        votes={"m|voice1@en": [dict(case=take, v="x", at=2000, reasons=["Robotic"])]},
                        reviews={"m|voice1@en": dict(takes={take: dict(v="v", comment="a bit fast")})},
                    )
                )
            )
            journal.write_text(
                json.dumps(
                    dict(
                        seq=1,
                        at="1970-01-01T00:00:00",
                        ops=[dict(p=["reviews", "m|voice1@en", "takes", take], v={})],
                    )
                )
                + "\n"
            )
            rows = rating_rows(state, journal, [1000, 3000])
        self.assertEqual(
            [(r["id"], r["speaker"], r["verdict"], r["reasons"], r["note"], r["page"]) for r in rows],
            [
                (f"pre:{take}", "voice1", "x", ["Robotic"], "a bit fast", 1),
                (f"review:{take}", "voice1", "v", [], "a bit fast", 0),
            ],
        )

    def test_a_tab_opened_before_a_deploy_keeps_its_page(self):
        with tempfile.TemporaryDirectory() as directory:
            state, journal = Path(directory) / "shared.json", Path(directory) / "journal.jsonl"
            votes = [
                dict(case="m+en:x:neutral+v+0", v="x", at=5000, reasons=["Wrong pace"]),
                dict(case="m+en:y:neutral+v+0", v="x", at=5000, reasons=["Too fast"]),
            ]
            state.write_text(json.dumps(dict(votes={"m|v@en": votes})))
            journal.write_text("")
            rows = rating_rows(state, journal, [1000, 3000])
        self.assertEqual([r["page"] for r in rows], [1, 2])

    def test_storing_votes_adds_new_ones_and_updates_changed_ones(self):
        import fieldgraph as fg

        with tempfile.TemporaryDirectory() as directory:
            p = fg.project("ratings", store=str(Path(directory) / "store"))
            row = dict(
                id="pre:t1",
                take="t1",
                speaker="v",
                stage="pre",
                verdict="x",
                reasons=["Robotic"],
                note=None,
                page=2,
            )
            self.assertEqual(store_ratings(p, [row]), (1, 0))
            changed = [{**row, "verdict": "v", "reasons": []}, {**row, "id": "pre:t2", "take": "t2"}]
            self.assertEqual(store_ratings(p, changed), (1, 1))
            self.assertEqual(store_ratings(p, changed), (0, 0))
            stored = p.sql("SELECT _id, verdict, reasons FROM ratings ORDER BY _id").to_pylist()
        self.assertEqual(
            stored,
            [
                dict(_id="pre:t1", verdict="v", reasons=[]),
                dict(_id="pre:t2", verdict="x", reasons=["Robotic"]),
            ],
        )


class PickTests(unittest.TestCase):
    def test_the_page_lists_every_failure_once(self):
        self.assertEqual(sorted(PAGE_ORDER), sorted(FAILURES))

    def test_cut_is_the_score_the_marks_disagree_with_least(self):
        self.assertEqual(cut([(0.9, True), (0.6, True), (0.2, False), (0.1, False)]), 0.4)
        self.assertIsNone(cut([(0.9, True), (0.6, True)]))

    def test_new_takes_sit_on_both_sides_of_the_cut_from_several_models(self):
        ranked = [(1 - i / 100, f"t{i}", f"m{i % 5}") for i in range(100)]
        picked = pick(ranked, 0.5, 10)
        scores = [s for s, _ in picked]
        self.assertEqual(len(picked), 10)
        self.assertEqual(sum(s >= 0.5 for s in scores), 6)
        self.assertEqual(max(s for s in scores if s < 0.5), 0.49)
        models = [int(t[1:]) % 5 for _, t in picked]
        self.assertTrue(all(models.count(m) <= 2 for m in models))

    def test_below_the_cut_one_take_per_score(self):
        ranked = [(0.9, "a", "m1"), (0.8, "b", "m2")] + [(0.03, f"z{i}", f"m{i + 3}") for i in range(9)]
        self.assertEqual([t for _, t in pick(ranked, 0.5, 4)][:3], ["a", "b", "z0"])

    def test_without_a_cut_the_highest_above_the_floor(self):
        ranked = [(0.9, "a", "m1"), (0.2, "b", "m2"), (0.01, "c", "m3")]
        self.assertEqual([t for _, t in pick(ranked, None, 10)], ["a", "b"])


class CalibrationTests(unittest.TestCase):
    def test_a_reason_shared_by_failures_teaches_each_its_own_direction(self):
        """Takes are too fast or too slow; listeners tick "Wrong pace" for both, never which. The fit
        still gives too fast to fast takes and too slow to slow ones; voice similarity, named alone,
        follows its own value."""
        rng = np.random.default_rng(2)
        # each value's draws depend on its name only, so adding a detector value leaves the others alone
        drawn = {
            name: iter(np.random.default_rng([2, zlib.crc32(name.encode())]).normal(size=1600))
            for name in FEATURES
        }
        takes, models, groups, detections = [], [], [], []
        for m in range(40):
            for t in range(40):
                d = Detections(**{name: float(next(values)) for name, values in drawn.items()})
                takes.append(f"model{m}+t{t}")
                models.append(f"model{m}")
                groups.append(f"voice{t % 4}")
                detections.append(d)
        votes = dict(take=[], verdict=[], reasons=[], note=[], page=[])
        for take, d in zip(takes, detections, strict=True):
            pace = 1 / (1 + np.exp(-(2.5 * abs(d.syllables_per_second) - 5)))
            voice = 1 / (1 + np.exp(-(-2.5 * d.ws_similarity - 4)))
            named = [
                r for r, p in (("Wrong pace", pace), ("Poor voice similarity", voice)) if rng.random() < p
            ]
            for key, value in zip(votes, (take, "x" if named else "v", named, None, 0), strict=True):
                votes[key].append(value)
        scale = [0.0] * len(FEATURES), [1.0] * len(FEATURES)
        result = calibrate(
            takes,
            models,
            groups,
            detections,
            [f"voice{i}" for i in range(4)],
            [scale[0]] * 4,
            [scale[1]] * 4,
            *votes.values(),
            [],
            [],
            [],
        )
        weights = {(f.failure, v.value, v.sign): v.weight for f in result.failures for v in f.values}
        self.assertGreater(weights["too_fast", "syllables_per_second", 1], 1.0)
        self.assertGreater(weights["too_slow", "syllables_per_second", -1], 1.0)
        self.assertGreater(weights["voice_similarity", "ws_similarity", -1], 1.0)
        self.assertLess(weights["voice_similarity", "ec_similarity", -1], 0.3)  # the floor: 0.2
        reasons = {r.reason: r.auc_kept for r in result.reasons}
        self.assertGreater(reasons["Wrong pace"], 0.85)
        self.assertGreater(reasons["Poor voice similarity"], 0.8)
        fitted = {f.failure for f in result.failures if f.fitted}
        self.assertNotIn("too_quiet", fitted)

    def test_votes_on_a_failures_takes_teach_its_detector(self):
        """Listeners keep or reject takes for voice similarity only; on the prosody check's page they vote
        takes with high arousal bad (-1) and the others fine (1). The prosody detector, which no pair
        vote names, is fitted on those votes and weighs arousal over its other values; a vote of 0 is
        left out."""
        rng = np.random.default_rng(3)
        takes, models, groups, detections = [], [], [], []
        for m in range(30):
            for t in range(20):
                takes.append(f"model{m}+t{t}")
                models.append(f"model{m}")
                groups.append("voice")
                detections.append(Detections(**{name: float(rng.normal()) for name in FEATURES}))
        votes = dict(take=[], verdict=[], reasons=[], note=[], page=[])
        for take, d in zip(takes, detections, strict=True):
            named = ["Poor voice similarity"] if d.ws_similarity < -1.5 else []
            for key, value in zip(votes, (take, "x" if named else "v", named, None, 0), strict=True):
                votes[key].append(value)
        checked = [
            (t, d) for t, d in zip(takes, detections, strict=True) if t.endswith(("+t0", "+t1", "+t2"))
        ]
        check_take = [t for t, _ in checked] + [takes[3]]
        check_vote = [-1 if d.arousal > 0.5 else 1 for _, d in checked] + [0]

        def fit(check_take, check_vote):
            result = calibrate(
                takes,
                models,
                groups,
                detections,
                ["voice"],
                [[0.0] * len(FEATURES)],
                [[1.0] * len(FEATURES)],
                *votes.values(),
                check_take,
                ["unnatural_prosody"] * len(check_take),
                check_vote,
            )
            return next(f for f in result.failures if f.failure == "unnatural_prosody")

        self.assertFalse(fit([], []).fitted)
        prosody = fit(check_take, check_vote)
        self.assertTrue(prosody.fitted)
        weights = {(v.value, v.sign): v.weight for v in prosody.values}
        self.assertGreater(weights["arousal", 1], 1.0)
        self.assertLess(max(w for k, w in weights.items() if k != ("arousal", 1)), 0.5)

    def test_check_votes_come_from_the_marks_of_failures(self):
        with tempfile.TemporaryDirectory() as directory:
            state = Path(directory) / "shared.json"
            marks = {
                "unnatural_prosody": {
                    "a": {"vote": -1},
                    "b": {"vote": 0, "side": "high"},
                    "c": {"heard": False},
                },
                "wer": {"a": {"vote": -1}},
                "flat": {"d": {"heard": None}},
            }
            state.write_text(json.dumps(dict(detectors=marks)))
            rows = check_vote_rows(state)
            self.assertEqual(
                [(r["id"], r["vote"]) for r in rows],
                [("unnatural_prosody:a", -1), ("unnatural_prosody:b", 0), ("unnatural_prosody:c", 1)],
            )
            import fieldgraph as fg

            p = fg.project("check-votes", store=str(Path(directory) / "store"))
            self.assertEqual(store_check_votes(p, rows), (3, 0))
            self.assertEqual(store_check_votes(p, [{**rows[1], "vote": -1}]), (0, 1))
            stored = p.sql("SELECT _id, vote FROM check_votes ORDER BY _id").to_pylist()
        self.assertEqual([r["vote"] for r in stored], [-1, -1, 1])


class GraphTests(unittest.TestCase):
    def test_detectors_and_their_calibration_run_on_clips(self):
        """The graph on a project holding the columns the benchmark stores, with stand-in models."""
        import fieldgraph as fg

        fakes = {name: fake(cls) for name, cls in failure_models.MODELS.items()}
        original = failure_models.MODELS
        failure_models.MODELS = fakes
        try:
            with tempfile.TemporaryDirectory() as directory:
                p = fg.project("failures", store=str(Path(directory) / "store"))
                rows, votes = fixture(Path(directory))
                clips = p.table("clips", rows)
                p.table(
                    "own_references", [dict(id=r["id"], similarity=None, reference_take=None) for r in rows]
                )
                repeats = {(r["model"], r["speaker"], r["case_id"]) for r in rows}
                p.table(
                    "repeats",
                    [
                        dict(
                            id="|".join(k),
                            model=k[0],
                            speaker=k[1],
                            case_id=k[2],
                            consistency=dict(minimum_similarity=0.8, intonation_rms=1.0, rate_ratio=1.1),
                        )
                        for k in sorted(repeats)
                    ],
                )
                contours = {(r["speaker"], r["case_id"]) for r in rows}
                p.table(
                    "contours",
                    [
                        dict(id="|".join(k), speaker=k[0], case_id=k[1], consensus=dict(contour=[0.0] * 12))
                        for k in sorted(contours)
                    ],
                )
                p.table("ratings", votes)
                p.table(
                    "check_votes",
                    [dict(id=f"glitch:{rows[0]['id']}", take=rows[0]["id"], failure="glitch", vote=-1)],
                )
                _, _, targets = failures.failure_graph(
                    p, clips, dict(device="cpu", events_model="m", events_revision="r")
                )
                job = p.run(*targets).wait()
                self.assertEqual(
                    job.status, "succeeded", p.sql("SELECT op, message FROM fg.errors").to_pylist()
                )
                scores = p.sql("SELECT score FROM failure_scores").to_pylist()
                self.assertEqual(len(scores), 48)
                rooms = p.sql("SELECT take, room FROM reference_rooms").to_pylist()
                self.assertEqual([r["take"] for r in rooms], ["references+v1"])
                self.assertIsNotNone(rooms[0]["room"]["rt"] or rooms[0]["room"]["rate"])
                self.assertTrue(all(0 <= s["score"]["voice_similarity"] <= 1 for s in scores))
                self.assertTrue(all(s["score"]["ignores_ellipsis"] is None for s in scores))
        finally:
            failure_models.MODELS = original


def fake(cls):
    """A stand-in for a model op of `failure_models`: its signature, empty but well-formed outputs."""
    outputs = {
        "DetectVoice": lambda: failure_models.VoiceActivity("ok", 0.032, [0.0] * 3 + [1.0] * 20 + [0.0] * 3),
        "EmbedEcapa": lambda: failure_models.EcapaEmbeddings("ok", [1.0, 0.0], [], [1.0, 0.0]),
        "TagFailureEvents": lambda: failure_models.EventScores(
            "ok", [failure_models.AudioEvent("Breathing", 0.0, 1.0, 0.1)]
        ),
        "EmbedSpeakerWindows": lambda: failure_models.SpeakerWindows("ok", 1.5, 0.75, [[1.0, 0.0]] * 6),
        "RateEmotion": lambda: failure_models.EmotionDimensions(
            "ok", 0.5, 0.5, 0.5, [failure_models.Emotion(0.0, 0.5, 0.5, 0.5)]
        ),
    }
    make = outputs[cls.__name__]
    namespace = dict(make=make)
    call = cls.__call__
    names = list(call.__code__.co_varnames[1 : call.__code__.co_argcount])
    exec(
        f"def __call__(self, {', '.join(names)}):\n    return [make() for _ in {names[0]}]",
        namespace,
    )
    namespace["__call__"].__annotations__ = call.__annotations__
    return type(cls.__name__, (), dict(__init__=lambda self, config: None, __call__=namespace["__call__"]))


def fixture(directory: Path):
    """Takes of 6 models of the pool (`criteria.POOL_MODELS`, the models its statistics read) in 2 voices
    with audio files and the stored columns `detect` reads, and votes."""
    from examples.speech.benchmark.criteria import POOL_MODELS

    rng = np.random.default_rng(0)
    rows, votes = [], []
    for m, name in enumerate(POOL_MODELS[:6]):
        for voice in ("v1", "v2"):
            for t in range(4):
                path = directory / f"m{m}{voice}{t}.wav"
                sf.write(
                    path,
                    tone(0.8, 0.1 + 0.02 * m) + rng.normal(0, 1e-3, int(0.8 * RATE)).astype(np.float32),
                    RATE,
                )
                take = f"{name}+en:c{t}:neutral+{voice}+0"
                rows.append(
                    dict(
                        id=take,
                        model=name,
                        speaker=voice,
                        language="en",
                        mode="clone",
                        case_id=f"en:c{t}:neutral",
                        text="Hello there, how are you?",
                        reference_audio=None,
                        reference_sha256=voice,
                        value=dict(audio=path, status="ok", duration_s=0.8, clipping_ratio=0.0),
                        signal=dict(status="ok", hop_s=0.0125, f0_hz=[180.0] * 64, energy_db=[-20.0] * 64),
                        asr=dict(
                            status="ok",
                            wer=0.1 * m,
                            cer=0.05 * m,
                            normalized_hypothesis="hello there how are you",
                            words=[
                                dict(word=w, start=0.1 * i, end=0.1 * i + 0.1, probability=0.9)
                                for i, w in enumerate("hello there how are you".split())
                            ],
                            word_marks=[dict(word=0, expected=None, missing=[])],
                        ),
                        features=dict(
                            pitch_range=2.0,
                            intonation_profile=[0.1 * i for i in range(12)],
                            marked_endings=[
                                dict(kind="question", pitch_range=2.0, pitch_slope=1.0, energy_delta=0.5)
                            ],
                        ),
                        pronunciation=dict(
                            status="ok", words=[dict(score=-1.0, expected="h e l o", detected="h e l o")]
                        ),
                        utmos=dict(utmosv2=3.0 - 0.2 * m),
                        nisqa=dict(status="ok", mos=3.0, coloration=3.0, discontinuity=3.0, noisiness=3.0),
                        events=dict(vocalization_score=0.01),
                        voice=dict(voice_similarity=0.8 - 0.05 * m),
                        speaker_embeddings=dict(windows=[], reference=None),
                    )
                )
                votes.append(
                    dict(
                        id=f"pre:{take}",
                        take=take,
                        speaker=voice,
                        stage="pre",
                        verdict="x" if m > 2 else "v",
                        reasons=["Poor voice similarity"] if m > 2 else [],
                        note=None,
                        page=2,
                    )
                )
    path = directory / "reference.wav"
    sf.write(path, np.concatenate([tone(1.0), np.zeros(RATE // 4, np.float32), tone(1.0)]), RATE)
    reference = dict(
        rows[0], id="references+v1", model="references", value=dict(rows[0]["value"], audio=path)
    )
    return [*rows, reference], votes


class StageTests(unittest.TestCase):
    def test_votes_say_bad_at_a_side_on_the_edge_or_fine(self):
        """WER judges missing, extra and repeated words and cut-offs: a take marked heard for one of them
        is bad for WER, whatever the others say. A -1 on pace at its fast side is fine at its slow side; a 0
        is on the edge of the side the take's value is nearer to."""
        from examples.speech.benchmark import stages

        marks = {
            "missing_words": {"t": dict(heard=False), "u": dict(heard=False)},
            "cut_off": {"t": dict(heard=True)},
            "pace": {"x": dict(vote=-1, side="high"), "y": dict(vote=0), "z": dict(vote=1)},
        }
        votes = stages.side_votes(marks, {"pace": {"x": 0.3, "y": -0.2, "z": 0.0}})
        self.assertEqual(votes[("wer", "high")], {"t": -1, "u": 1})
        self.assertEqual(votes[("cer", "high")], votes[("wer", "high")])
        self.assertEqual(votes[("pace", "high")], {"x": -1, "z": 1})
        self.assertEqual(votes[("pace", "low")], {"x": 1, "y": 0, "z": 1})
        self.assertEqual(stages.sides_of("metallic"), [("quality", "high")])
        self.assertEqual(stages.sides_of("too_slow"), [("pace", "low")])
        self.assertEqual(stages.sides_of("glitch"), [("glitch", "high")])

    def test_a_weak_detector_may_flag_more_of_the_clean_takes(self):
        """The same scores: 20 rejected takes at 0.5, 100 clean ones of which 10 at 0.5 too. WER may flag
        5 % of the clean takes, so its cut stays above 0.5; prosody may flag 12 %, so it catches them."""
        from examples.speech.benchmark import stages

        scores = {f"bad{k}": 0.5 for k in range(20)} | {
            f"clean{k}": 0.5 if k < 10 else 0.1 for k in range(100)
        }
        kept = {f"clean{k}" for k in range(100)}
        rejected = {(name, "high"): {f"bad{k}" for k in range(20)} for name in ("wer", "unnatural_prosody")}
        values = {"wer": scores, "unnatural_prosody": scores}
        rows = {r["id"]: r for r in stages.threshold_rows({}, values, kept, rejected, set())}
        self.assertGreater(rows["wer"]["high"], 0.5)
        self.assertLess(rows["unnatural_prosody"]["high"], 0.5)

    def test_the_calibrate_deck_deals_takes_near_the_cuts_first(self):
        from examples.speech.benchmark.rating.calibrate import pick

        def row(take, failure, score, stage=1, verdict=1):
            return dict(
                take=take,
                failure=failure,
                stage=stage,
                importance="major",
                score=score,
                low=None,
                high=0.5,
                verdict=verdict,
            )

        takes = {f"{lang}{k}": (f"pair-{lang}{k % 4}", lang) for lang in ("en", "pl") for k in range(50)}
        rows = [row(t, "wer", int(t[2:]) / 50) for t in takes] + [
            row(t, "quality", 1 - int(t[2:]) / 50, stage=2) for t in takes
        ]
        rows += [row("en24", "no_speech", 1.0, stage=0, verdict=-1)]
        deck = pick(rows, takes, [("wer", "high"), ("quality", "high")], budget=20)
        self.assertEqual([d["random"] for d in deck], [k % 5 == 4 for k in range(20)])
        self.assertEqual([d["take"][:2] for d in deck if not d["random"]][:4], ["en", "pl", "en", "pl"])
        first = [d["take"] for d in deck if not d["random"]][:6]
        self.assertTrue(all(abs(int(t[2:]) - 25) <= 6 for t in first), first)
        self.assertNotIn("en24", first)  # a take an earlier stage stops marks no wer or quality
        again = pick(rows, takes, [("wer", "high"), ("quality", "high")], marked=first, budget=20)
        self.assertFalse(set(first) & {d["take"] for d in again})

    def test_the_calibrate_marks_set_the_limits(self):
        from examples.speech.benchmark import stages

        calib = {
            "a": {"marks": {"wer": -1, "pace": 1}},
            "b": {"marks": {"wer": 1, "pace": "?"}},
            "c": {"marks": {"wer": 0}},
        }
        marks = stages.calib_marks(calib)
        self.assertEqual(
            marks,
            {"wer": {"a": {"vote": -1}, "b": {"vote": 1}, "c": {"vote": 0}}, "pace": {"a": {"vote": 1}}},
        )
        votes = stages.side_votes(marks, {"wer": {"a": 0.4, "b": 0.0, "c": 0.1}, "pace": {"a": 0.0}})
        rows = {
            r["id"]: r
            for r in stages.threshold_rows(votes, {"wer": {"a": 0.4, "b": 0.0, "c": 0.1}}, set(), {}, set())
        }
        self.assertTrue(0.1 < rows["wer"]["high"] < 0.4)
        self.assertIsNone(rows["glitch"]["high"])  # no mark failed it yet

    def test_the_voting_page_draws_the_checks_a_take_fails_at_a_spot(self):
        from examples.speech.benchmark.rating.segments import check_failures, take_segments

        checks, drawn = check_failures()
        self.assertEqual(checks["pause_period"], ("ignores_period",))
        self.assertNotIn("cut_off", checks["wer"])  # the end of every take is no spot
        self.assertNotIn("cer", checks)  # its failures are wer's
        self.assertEqual(drawn["cer"], "wer")
        self.assertNotIn("quality", checks)  # judged on the whole take
        self.assertNotIn("quality", drawn)
        self.assertEqual(
            take_segments({}, None, 0, checks, failing=set()), {}
        )  # a check the take passes draws nothing

    def test_the_voting_page_gets_the_checks_each_of_its_takes_fails(self):
        from examples.speech.benchmark.rating.detected import detected

        rows = [
            {"take": "b", "failure": "wer"},
            {"take": "a", "failure": "pace"},
            {"take": "b", "failure": "cer"},
            {"take": "off-page", "failure": "wer"},
        ]
        self.assertEqual(detected(rows, {"a", "b", "c"}), {"a": ["pace"], "b": ["cer", "wer"]})

    def test_the_voting_page_marks_the_checks_of_each_stage(self):
        import json
        import re

        from examples.speech.benchmark import stages

        page = (Path(__file__).parents[1] / "rating" / "index.html").read_text()
        start = page.index("const STAGES = [") + len("const STAGES = ")
        offered = json.loads(re.sub(r",\s*\]", "]", page[start : page.index("];", start) + 1]))
        names = [name for name, _ in stages.STAGES] + ["minor"]
        self.assertEqual([key for key, _, _ in offered], names)
        for i, (key, _, items) in enumerate(offered):
            marked = sorted(
                c for checks, *_ in items for c in ([checks] if isinstance(checks, str) else checks)
            )
            checks = sorted(name for name, at in stages.STAGE_OF.items() if at == i and name in stages.CHECKS)
            self.assertEqual(marked, checks, key)

    def test_a_reason_naming_several_failures_judges_each_of_their_checks(self):
        """ "Artifacts" names metallic, glitch and clipping: a take rejected for it judges quality and glitch."""
        from examples.speech.benchmark import stages

        rejected = stages.rejected_takes([dict(take="t", reasons=["Artifacts"])])
        self.assertIn("t", rejected[("quality", "high")])
        self.assertIn("t", rejected[("glitch", "high")])

    def test_a_minor_fixed_limit_fails_few_of_the_takes_listeners_kept(self):
        """The comma pause's long side fails at 0.6 s; 20 of 100 kept takes pause 0.8 s there, so the limit
        moves above 0.8 s. The period pause, a major check, keeps its fixed limit."""
        from examples.speech.benchmark import stages

        pauses = {f"kept{k}": 0.8 if k < 20 else 0.3 for k in range(100)}
        kept = set(pauses)
        rows = {
            r["id"]: r
            for r in stages.threshold_rows(
                {}, {"pause_comma": pauses, "pause_period": pauses}, kept, {}, set()
            )
        }
        self.assertGreater(rows["pause_comma"]["high"], 0.8)
        self.assertEqual(rows["pause_period"]["high"], stages.LONG_PAUSE_S["period"])

    def test_a_minor_check_listeners_do_not_hear_fails_only_its_rarest_takes(self):
        """The comma pause fails 8 of 200 voted takes; listeners kept 4 of those, as often as the rest (half), so
        it fails only above all but 0.5 % of the kept takes. The exclamation pause fails 8 takes listeners all
        rejected, and keeps its limit."""
        from examples.speech.benchmark import stages

        kept, refused = {f"k{i}" for i in range(100)}, {f"r{i}" for i in range(100)}
        comma = (
            {t: 0.2 for t in kept | refused}
            | {f"k{i}": 2.0 + i for i in range(4)}
            | {f"r{i}": 2.0 for i in range(4)}
        )
        bang = {t: 0.2 for t in kept | refused} | {f"r{i}": 3.0 for i in range(8)}
        values = {"pause_comma": comma, "pause_exclamation": bang}
        rows = {r["id"]: r for r in stages.threshold_rows({}, values, kept, {}, refused)}
        self.assertGreater(rows["pause_comma"]["high"], 4.0)
        self.assertEqual(rows["pause_exclamation"]["high"], stages.LONG_PAUSE_S["exclamation"])

    def test_a_threshold_counts_the_takes_listeners_rejected_for_its_failure(self):
        """Votes -1 at 0.95 put the fail cut below them; 20 takes listeners rejected as cut off at 0.7
        (WER) move it below those, since 50 kept takes score 0.1, also beside votes 1 at 0.8 (the cut that
        disagrees least: 2 against 20); not when it would flag more than 5 % of the takes the failure is not
        on. Votes 0 at 0.9 put the fail cut above them and the edge cut below."""
        from examples.speech.benchmark import stages

        votes = {("wer", "high"): {f"yes{k}": -1 for k in range(3)}}
        wer = {f"yes{k}": 0.95 for k in range(3)} | {f"no{k}": 0.8 for k in range(2)}
        wer |= {f"kept{k}": 0.1 for k in range(50)} | {f"cut{k}": 0.7 for k in range(20)}
        kept = {f"kept{k}" for k in range(50)}
        rejected = {("wer", "high"): {f"cut{k}" for k in range(20)}}

        def rows(rejected):
            return {r["id"]: r for r in stages.threshold_rows(votes, {"wer": wer}, kept, rejected, set())}

        voted = rows(rejected)["wer"]
        self.assertLess(voted["high"], 0.7)
        self.assertEqual(voted["bad"], 23)
        votes[("wer", "high")] |= {f"no{k}": 1 for k in range(2)}
        self.assertGreater(rows({})["wer"]["high"], 0.8)
        judged = rows(rejected)["wer"]
        self.assertLess(judged["high"], 0.7, "listeners' rejections count beside the votes")
        self.assertEqual(judged["bad"], 23)
        wer |= {f"also{k}": 0.7 for k in range(10)}  # it would flag 10 of 62 clean takes there
        kept |= {f"also{k}" for k in range(10)}
        self.assertGreater(rows(rejected)["wer"]["high"], 0.7)
        votes[("wer", "high")] |= {"edge0": 0, "edge1": 0}
        wer |= {"edge0": 0.9, "edge1": 0.9}
        edged = rows({})["wer"]
        self.assertGreater(edged["high"], 0.9)
        self.assertLess(edged["high_edge"], 0.9)
        self.assertGreater(edged["high_edge"], 0.8)

    def test_a_pair_is_out_where_a_check_really_fails_more_than_its_limit(self):
        """40 takes per model x voice. A pair without speech in half its takes, one with a high word error rate in 40 %
        and one clipped in a quarter are out at their stage; one the glitch detector fires on in 60 %
        is not, because it fires as often on takes listeners kept, so its threshold sits above it; one reading 40 % faster than the
        other models on the same text is out, one 10 % faster is not, and so for 30 % and 10 % slower; a minor check failing every
        take only lowers the points."""
        import fieldgraph as fg
        from examples.speech.benchmark import stages

        def take(
            model, k, clipped=0.0, swaps=0.0, rate=5.0, wer=0.0, comma=0.3, rise=None, lead=0.1, **failing
        ):
            score = {name: 0.1 for name in FAILURES} | {name: 0.9 for name in failing}
            name = f"{model}+a+{k}"
            values = {
                "clipped_share_1s": clipped,
                "accent_swaps": swaps,
                "accent_swap_phones": 10.0,
                "syllables_per_second": rate,
                "unmarked_pause_s": 0.1,
                "lead_to_words_s": lead,
                "trail_after_words_s": 0.1,
                "comma_pause_s": comma,
                "period_pause_s": 0.5,
                "ellipsis_pause_s": 0.8,
                "colon_pause_s": 0.5,
                "question_pause_s": 0.5,
                "exclamation_pause_s": 0.5,
                **{f"{kind}_pause_long_s": 0.5 for kind in ("period", "colon", "question", "exclamation")},
                "comma_pause_long_s": comma,
                "ellipsis_pause_long_s": 0.8,
                "pitch_spread_st": 9.0,
                "question_rise": rise,
                "pitch_range": 4.0,
                "exclamation_energy": -2.0,
                "exclamation_range": 7.0,
            }
            asr = dict(wer=wer, cer=wer / 2)
            return dict(
                id=name, take=name, model=model, speaker="a", status="ok", score=score, values=values, asr=asr
            )

        rows = [take("clean", k) for k in range(40)]
        rows += [take("silent", k, **({"no_speech": True} if k % 2 else {})) for k in range(40)]
        rows += [take("skipping", k, wer=0.5 if k % 5 < 2 else 0.0) for k in range(40)]
        rows += [take("clipping", k, clipped=0.02 if k % 4 == 0 else 0.005) for k in range(40)]
        rows += [take("glitchy", k, **({"glitch": True} if k % 5 < 3 else {})) for k in range(40)]
        rows += [take("rushing", k, rate=7.0) for k in range(40)]
        rows += [take("brisk", k, rate=5.5) for k in range(40)]
        rows += [take("dragging", k, rate=3.0) for k in range(40)]
        rows += [take("unhurried", k, rate=4.5) for k in range(40)]
        rows += [take("commas", k, comma=0.0) for k in range(40)]
        # questions in 4 of 40 takes: the clean model asks them, this one falls flat on every one
        rows = [
            r | dict(values=r["values"] | {"question_rise": 2.0}) if r["model"] == "clean" and k < 4 else r
            for k, r in [(int(r["take"].rsplit("+", 1)[1]), r) for r in rows]
        ]
        rows += [take("flat_questions", k, rise=-12.0 if k < 4 else None) for k in range(40)]
        rows += [take("accented", k, swaps=2.0 if k % 2 else 0.0) for k in range(40)]  # 0.1 per phone
        rows += [take("late", k, lead=1.2) for k in range(40)]
        rows += [take("prompt", k, lead=0.9) for k in range(40)]
        # the other models of voice "a" swap nothing: the voice's median is 0
        checked = ("no_speech", "wer", "glitch")
        values = {n: {f"yes{k}": 0.9 for k in range(4)} | {f"no{k}": 0.1 for k in range(4)} for n in checked}
        for n in checked:
            values[n] |= {f"kept{k}": 0.9 if n == "glitch" and k % 2 else 0.0 for k in range(60)}
        votes = {
            (n, "high"): {t: -1 if t.startswith("yes") else 1 for t in values[n] if t[0] in "yn"}
            for n in checked
        }
        kept = {f"kept{k}" for k in range(60)}
        thresholds = {r["id"]: r for r in stages.threshold_rows(votes, values, kept, {}, set())}
        self.assertGreater(thresholds["glitch"]["high"], 0.9)
        self.assertLess(thresholds["no_speech"]["fpr_high"], 0.06)
        self.assertEqual(thresholds["quality"]["weight"], 0.0)  # no votes: no threshold, no weight
        self.assertIsNone(thresholds["pause_comma"]["limit_share"])  # minor
        with tempfile.TemporaryDirectory() as directory:
            p = fg.project("stages", store=str(Path(directory) / "store"))
            # takes a model no longer speaks (a voice dropped from its adapter) stay stored but are not judged
            asked = [r["take"] for r in rows]
            rows += [take("dropped", k, no_speech=True) for k in range(40)]
            p.table("failure_scores", [{k: v for k, v in r.items() if k != "asr"} for r in rows])
            p.table("detections", [dict(id=r["id"], take=r["take"], asr=r["asr"]) for r in rows])
            p.table("requests", [dict(id=t) for t in asked])
            stages.store_thresholds(p, list(thresholds.values()))
            job = p.run(*stages.stage_graph(p)).wait()
            self.assertEqual(job.status, "succeeded", p.sql("SELECT op, message FROM fg.errors").to_pylist())
            out = {r["model"]: r for r in p.sql("SELECT * FROM benchmark_stages").to_pylist()}
            self.assertNotIn("dropped", out)
            self.assertEqual(out["clean"]["out_at"], "passed")
            self.assertEqual(out["silent"]["out_at"], "valid")
            self.assertTrue(out["silent"]["out_by"].startswith("no_speech 50%"))
            self.assertIsNone(out["silent"]["words"])  # not judged after it is out
            self.assertEqual(out["skipping"]["out_at"], "words")
            self.assertLessEqual(out["skipping"]["points"], 0.6)  # its takes with word errors count 0
            self.assertEqual(out["clipping"]["out_at"], "valid")
            self.assertEqual(out["glitchy"]["out_at"], "passed")
            self.assertEqual(out["rushing"]["out_at"], "delivery")
            self.assertTrue(out["rushing"]["out_by"].startswith("pace 100%"))
            self.assertEqual(out["brisk"]["out_at"], "passed")
            self.assertEqual(out["dragging"]["out_at"], "delivery")
            self.assertTrue(out["dragging"]["out_by"].startswith("pace 100%"))
            self.assertEqual(out["unhurried"]["out_at"], "passed")
            self.assertEqual(out["commas"]["out_at"], "passed")
            self.assertEqual(out["accented"]["out_at"], "words")
            self.assertTrue(out["accented"]["out_by"].startswith("different_accent"))
            self.assertTrue(out["late"]["out_by"].startswith("lead_silence 100%"))
            self.assertEqual(out["prompt"]["out_at"], "passed")
            self.assertLess(out["commas"]["minor"], out["clean"]["minor"])
            self.assertLess(out["commas"]["points"], out["clean"]["points"])
            # 4 flat questions count as a check of the pair judged on 4 takes (weight 4 / 14), not as a
            # check in 4 of its 40 takes (a loss under 0.004)
            self.assertLess(out["flat_questions"]["points"], out["clean"]["points"] - 0.006)


if __name__ == "__main__":
    unittest.main()
