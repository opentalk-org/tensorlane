"""Failure detectors, their calibration against listeners' votes, and a 0-1 score per failure.

`FAILURES` lists every failure a listener can tick on the rating page, the page's reasons that
name it and the detector values that measure it. Failures share values: one measurement of the
speaking rate serves too fast, too slow and uneven tempo, and each of them has its own score.

- `detect` measures every detector value of a take from the stored model outputs and its audio.
- `calibrate` fits each failure's detector on the votes of the train models: a logistic score
  with a non-negative weight per value (each value's direction is fixed in `FAILURES`). A
  listener names the worst failures and often leaves out a smaller one, so a take rejected for
  other failures counts only a little against this one. Votes on one failure's takes (the checks
  page) count for that failure alone. It reports, on the valid models, how
  well each score separates the takes named with the failure, and its recall and precision at
  each threshold.
- `score` gives a take each failure's score; a threshold per failure turns it into yes or no.

Values are standardized within the takes of one voice (a reference voice; for a model's built-in
voices, all of them of one language), so a value says how a take compares with the other models
speaking the same voice: the comparison a listener makes.
"""

import hashlib
import math
from dataclasses import dataclass, fields, make_dataclass

import numpy as np

from .alignment import tokens
from .audio import load_audio, resample
from .criteria import POOL_SQL, REPEAT_SPEAKER_FLOOR, contour_agreement, contour_spread
from .failure_artifacts import clipping_values, glitches, sibilance, sibilant_values
from .failure_prosody import (
    emotion_values,
    k_power,
    k_weighted,
    loudness_step,
    pitch_spread,
    question_rise,
    semitones,
)
from .failure_timing import energy, timing_values
from .failure_voice import (
    STYLE_P90,
    Room,
    band_snr,
    breaths,
    compared,
    energy_db,
    room,
    speech_frames,
    style_distance,
    voice_change,
    voice_drift,
)
from .failure_words import ACCENT_SWAP_RATE, FILLERS, NO_SPEECH_S, audible_runs, phone_error_rate, word_values

RATE = 16000


@dataclass
class Detections:
    """Every detector value of a take; None where it cannot be measured."""

    # Voice: cosine to the reference recording of the take's speech (its 3 s windows that are mostly
    # speech; the whole take when none is), and of its worst such window
    ws_similarity: float | None = None
    ws_window_min: float | None = None
    ws_window_spread: float | None = None
    ws_window_slope: float | None = None
    ec_similarity: float | None = None
    ec_window_min: float | None = None
    ec_window_spread: float | None = None
    ec_window_slope: float | None = None
    repeat_similarity: float | None = None
    voice_change: float | None = None
    voice_drift: float | None = None
    # Accent (on takes whose words were mostly heard as written) and pronunciation (None on a take
    # that is garbled, WER 0.5 or more, cut off or without speech: a speech defect is not heard there)
    accent_swaps: float | None = None
    accent_swap_phones: float | None = None
    accent_swap_rate: float | None = None
    mispronounced_share: float | None = None
    phone_error_rate: float | None = None
    low_pronunciation_share: float | None = None
    pronunciation_mean: float | None = None
    sibilant_shift_oct: float | None = None
    sibilant_shift_specific: float | None = None
    band_edge_oct: float | None = None
    # Words (`failure_words`)
    extra_speech_s: float | None = None
    missing_word_count: float | None = None
    end_missing_words: float | None = None
    repeated_word_count: float | None = None
    filler_s: float | None = None
    fillers: float | None = None
    vocalization: float | None = None
    speech_s: float | None = None
    spoken_s: float | None = None
    # Timing (`failure_timing`)
    lead_to_words_s: float | None = None
    trail_after_words_s: float | None = None
    trail_silence_s: float | None = None
    end_level_db: float | None = None
    end_decay_s: float | None = None
    end_energy_db: float | None = None
    comma_pause_s: float | None = None
    period_pause_s: float | None = None
    colon_pause_s: float | None = None
    question_pause_s: float | None = None
    exclamation_pause_s: float | None = None
    ellipsis_pause_s: float | None = None
    comma_pause_long_s: float | None = None
    period_pause_long_s: float | None = None
    colon_pause_long_s: float | None = None
    question_pause_long_s: float | None = None
    exclamation_pause_long_s: float | None = None
    ellipsis_pause_long_s: float | None = None
    unmarked_pause_s: float | None = None
    odd_pause_s: float | None = None
    syllables_per_second: float | None = None
    speech_syllables_per_second: float | None = None
    rate_spread: float | None = None
    rate_drift: float | None = None
    rate_change: float | None = None
    # Timbre and artifacts (`failure_artifacts`)
    utmos: float | None = None
    nisqa_mos: float | None = None
    nisqa_coloration: float | None = None
    spectral_flatness: float | None = None
    harmonicity_db: float | None = None
    synthesizer: float | None = None
    clipping_ratio: float | None = None
    clipped_share_1s: float | None = None
    near_peak_share_1s: float | None = None
    dropouts: float | None = None
    replayed_chunks: float | None = None
    unworded_s: float | None = None
    glitch_events: float | None = None
    # Room, noise and breath (`failure_voice`); room and style against the voice's reference recording
    nisqa_noisiness: float | None = None
    noise: float | None = None
    noise_band_snr_db: float | None = None
    echo: float | None = None
    room: float | None = None
    reverb_tail_db: float | None = None
    room_rt_change: float | None = None
    room_noise_drop_db: float | None = None
    room_spectrum_db: float | None = None
    room_tilt_db_oct: float | None = None
    breath_s_per_min: float | None = None
    breath_db: float | None = None
    breathing: float | None = None
    breathing_mean: float | None = None
    style_pitch_change: float | None = None
    style_range_change: float | None = None
    style_energy_change: float | None = None
    style_rate_change: float | None = None
    # Prosody (`failure_prosody`)
    question_rise: float | None = None
    exclamation_energy: float | None = None
    exclamation_range: float | None = None
    statement_end_rise: float | None = None
    pitch_range: float | None = None
    pitch_ratio: float | None = None
    pitch_spread_st: float | None = None
    style_distance: float | None = None
    contour_spread: float | None = None
    contour_agreement: float | None = None
    energy_spread_db: float | None = None
    arousal: float | None = None
    valence: float | None = None
    arousal_spread: float | None = None
    emotion_change: float | None = None
    arousal_change: float | None = None
    exclamation_arousal: float | None = None
    repeat_intonation: float | None = None
    # Loudness
    loudness_lufs: float | None = None
    loudness_range: float | None = None
    loudness_step: float | None = None


FEATURES = tuple(f.name for f in fields(Detections))


# Each failure a listener can tick: its label, the reasons of the rating page that name it alone,
# and the detector values that measure it, each with the direction in which it gets worse.
# `rules` = ((value, centre, scale), ...): a failure a physical quantity decides (seconds, dB, a
# rate) scores the highest sigmoid((value - centre) / scale) of its rules instead of a fit; the
# centres come from listeners' marks and notes on the threshold page and from faults injected into
# clean takes. `min_words`: below this many words of text, or
# below NO_SPEECH_S of speech, there is no score, as a word or two (or none) cannot tell an accent,
# a tempo, a style or a voice. Several failures share values; each has its own score. A value whose
# direction depends on the take appears with both signs: the fit keeps the one that predicts the votes.
FAILURES = {
    "voice_similarity": dict(
        label="Poor voice similarity",
        reasons=("Poor voice similarity",),
        values=(
            ("ws_similarity", -1),
            ("ec_similarity", -1),
            ("ws_window_min", -1),
            ("ec_window_min", -1),
            # listeners hear a cleaner, more tonal or livelier take than the reference as another voice:
            # with these the held-out AUC on their rejections goes 0.72 -> 0.78 (English), 0.68 -> 0.71 (Polish)
            ("noise_band_snr_db", 1),
            ("harmonicity_db", 1),
            ("room_rt_change", 1),
            ("room_spectrum_db", 1),
            ("style_pitch_change", 1),
            ("spectral_flatness", -1),
            ("arousal", 1),
            ("valence", -1),
        ),
        min_words=1,
    ),
    "voice_changes": dict(
        label="Voice changes mid-sample",
        reasons=("Voice changes mid-sample",),
        values=(("voice_change", 1), ("voice_drift", 1)),
        rules=(("voice_change", 0.25, 0.03), ("voice_drift", 0.40, 0.03)),
        min_words=4,
    ),
    "continuation": dict(
        label="Differs from the take before",
        reasons=("Differs from the take before",),
        values=(("repeat_similarity", -1),),
        rules=(("repeat_similarity", REPEAT_SPEAKER_FLOOR, -0.03),),
        min_words=1,
    ),
    "style_differs": dict(
        label="Style differs from reference",
        reasons=("Style differs from reference",),
        values=(("style_distance", 1),),
        rules=(("style_distance", 1.0, 0.1),),
        min_words=2,
    ),
    "different_accent": dict(
        label="Different accent",
        reasons=("Different accent",),
        values=(("accent_swap_rate", 1),),
        rules=(("accent_swap_rate", ACCENT_SWAP_RATE, 0.03),),
        min_words=3,
    ),
    "mispronunciation": dict(
        label="Mispronunciation",
        reasons=("Mispronunciation",),
        values=(("mispronounced_share", 1),),
        rules=(("mispronounced_share", 0.07, 0.015),),
        min_words=1,
    ),
    "speech_defect": dict(
        label="Speech defect",
        reasons=("Speech defect", "Lisp", "Lisp / speech defect"),
        values=(("sibilant_shift_specific", -1), ("sibilant_shift_oct", -1)),
        rules=(("sibilant_shift_specific", -0.3, -0.05),),
        min_words=3,
    ),
    "extra_words": dict(
        label="Extra / hallucinated words",
        reasons=("Extra words / hallucination", "Extra words", "Hallucination"),
        values=(("extra_speech_s", 1),),
        rules=(("extra_speech_s", 0.15, 0.03),),
        min_words=1,
    ),
    "missing_words": dict(
        label="Missing words",
        reasons=("Missing words",),
        values=(("missing_word_count", 1),),
        rules=(("missing_word_count", 0.5, 0.15),),
    ),
    "repeated_words": dict(
        label="Repeated words",
        reasons=("Repeated words", "Stutter", "Repeated words / stutter"),
        values=(("repeated_word_count", 1),),
        rules=(("repeated_word_count", 0.5, 0.15),),
        min_words=1,
    ),
    "filler": dict(
        label="Added filler (uh, yyy, hmm)",
        reasons=("Added filler (uh, yyy)",),
        values=(("filler_s", 1), ("fillers", 1), ("vocalization", 1)),
        min_words=1,
    ),
    "cut_off": dict(
        label="Ending word cut off",
        reasons=("Cut off",),
        values=(("end_missing_words", 1), ("end_level_db", 1), ("end_decay_s", -1)),
        rules=(("end_level_db", -20.0, 3.0), ("end_missing_words", 0.5, 0.15)),
    ),
    "no_speech": dict(
        label="No speech",
        reasons=("No speech", "Empty / silence only"),
        values=(("spoken_s", -1),),
        rules=(("spoken_s", NO_SPEECH_S, -0.03),),
    ),
    "lead_silence": dict(
        label="Long silence at start",
        reasons=("Long silence at start",),
        values=(("lead_to_words_s", 1),),
        rules=(("lead_to_words_s", 0.57, 0.05),),
    ),
    "trail_silence": dict(
        label="Long silence at end",
        reasons=("Long silence at end",),
        values=(("trail_after_words_s", 1),),
        rules=(("trail_after_words_s", 0.65, 0.06),),
    ),
    "metallic": dict(
        label="Metallic / robotic",
        reasons=("Metallic / robotic", "Metallic", "Robotic"),
        values=(
            ("spectral_flatness", -1),
            ("harmonicity_db", 1),
            ("nisqa_coloration", -1),
            ("utmos", -1),
            ("nisqa_mos", -1),
            ("synthesizer", 1),
            # what listeners call artifacts: unsteady voice, sounds after the text, echo;
            # held-out AUC on "Artifacts" and "Noisy" 0.69 -> 0.80 (English), 0.75 -> 0.82 (Polish)
            ("ws_window_min", -1),
            ("extra_speech_s", 1),
            ("echo", 1),
        ),
    ),
    "glitch": dict(
        label="Choppy / clicks / glitches / distortion",
        reasons=(
            "Choppy / clicks / glitch / distortion",
            "Choppy / clicks / glitch",
            "Choppy",
            "Clicks",
            "Glitch",
            "Distortion",
        ),
        # and an abrupt end: no decay or silence after the last word; fitted from these, the
        # score's AUC on the takes listeners rejected for artifacts is 0.61 (Polish) and 0.67 (English), the
        # rule on glitch events alone 0.53 and 0.51
        values=(
            ("glitch_events", 1),
            ("dropouts", 1),
            ("replayed_chunks", 1),
            ("unworded_s", 1),
            ("end_decay_s", -1),
            ("trail_silence_s", -1),
        ),
    ),
    "clipping": dict(
        label="Clipping (waveform)",
        reasons=("Clipping",),
        values=(("clipped_share_1s", 1), ("near_peak_share_1s", 1)),
        rules=(("clipped_share_1s", 1e-3, 3e-4), ("near_peak_share_1s", 4e-3, 1e-3)),
    ),
    "noise": dict(
        label="Background noise",
        reasons=("Noisy",),
        values=(("noise_band_snr_db", -1), ("nisqa_noisiness", -1), ("noise", 1)),
        rules=(("noise_band_snr_db", 12.0, -1.5),),
    ),
    "echo": dict(
        label="Echo",
        reasons=("Echo", "Reverb", "Echo / reverb"),
        values=(("reverb_tail_db", 1), ("echo", 1), ("room", 1), ("nisqa_coloration", -1)),
    ),
    "different_room": dict(
        label="Different room / mic than reference",
        reasons=("Different room or mic", "Different room", "Different mic"),
        values=(
            ("room_rt_change", 1),
            ("room_noise_drop_db", 1),
            ("room_spectrum_db", 1),
            ("room_tilt_db_oct", 1),
            ("nisqa_coloration", -1),
        ),
    ),
    "breathing": dict(
        label="Too much breathing",
        reasons=("Too much breathing",),
        values=(("breath_s_per_min", 1), ("breath_db", 1), ("breathing", 1), ("breathing_mean", 1)),
    ),
    "flat": dict(
        label="Flat prosody",
        reasons=("Flat / monotone", "Flat", "Monotone"),
        values=(("pitch_spread_st", -1),),
        rules=(("pitch_spread_st", 4.5, -0.4),),
        min_words=4,
    ),
    "unnatural_prosody": dict(
        label="Unnatural prosody",
        reasons=("Unnatural prosody",),
        values=(
            ("contour_agreement", -1),
            ("repeat_intonation", 1),
            ("statement_end_rise", 1),
            ("pitch_range", 1),
            ("pitch_range", -1),
            ("utmos", -1),
            ("nisqa_mos", -1),
            ("emotion_change", 1),
            ("arousal", 1),
            ("arousal_change", 1),
            ("odd_pause_s", 1),
        ),
        min_words=4,
    ),
    "question": dict(
        label="Question not asked",
        reasons=("Question not asked",),
        values=(("question_rise", -1),),
        rules=(("question_rise", 0.0, -1.0),),
    ),
    "exclamation": dict(
        label="Exclamation not stressed",
        reasons=("Exclamation not stressed",),
        values=(("exclamation_energy", -1), ("exclamation_range", -1), ("exclamation_arousal", -1)),
    ),
    "too_expressive": dict(
        label="Too expressive",
        reasons=("Too expressive",),
        values=(
            ("pitch_range", 1),
            ("contour_spread", 1),
            ("energy_spread_db", 1),
            ("pitch_ratio", 1),
            ("arousal", 1),
            ("arousal_change", 1),
            ("arousal_spread", 1),
        ),
        min_words=4,
    ),
    "continuing": dict(
        label="Ends as if continuing",
        reasons=("Ends as if continuing",),
        values=(("statement_end_rise", 1), ("end_energy_db", 1), ("trail_silence_s", -1)),
    ),
    "too_fast": dict(
        label="Too fast",
        reasons=("Too fast",),
        values=(("syllables_per_second", 1),),
        rules=(("syllables_per_second", 6.0, 0.2),),
        min_words=3,
    ),
    "too_slow": dict(
        label="Too slow",
        reasons=("Too slow",),
        values=(("speech_syllables_per_second", -1), ("syllables_per_second", -1)),
        rules=(("speech_syllables_per_second", 3.3, -0.2),),
        min_words=3,
    ),
    "uneven_tempo": dict(
        label="Uneven tempo",
        reasons=("Uneven tempo", "Speeds up", "Slows down", "Uneven tempo / speeds up"),
        values=(("rate_drift", 1), ("rate_drift", -1), ("rate_spread", 1)),
        rules=(("rate_change", 0.3, 0.05),),
        min_words=6,
    ),
    "odd_pauses": dict(
        label="Odd pauses",
        reasons=("Odd pauses",),
        values=(("odd_pause_s", 1), ("unmarked_pause_s", 1)),
        rules=(("odd_pause_s", 0.2, 0.03),),
    ),
    "ignores_ellipsis": dict(
        label="Ignores …",
        reasons=("Ignores …",),
        values=(("ellipsis_pause_s", -1),),
        rules=(("ellipsis_pause_s", 0.25, -0.03),),
    ),
    "ignores_comma": dict(
        label="Ignores ,",
        reasons=("Ignores ,",),
        values=(("comma_pause_s", -1),),
        rules=(("comma_pause_s", 0.015, -0.005),),
    ),
    "ignores_period": dict(
        label="Ignores .",
        reasons=("Ignores .",),
        values=(("period_pause_s", -1),),
        rules=(("period_pause_s", 0.08, -0.02),),
    ),
    "ignores_colon": dict(
        label="Ignores :",
        reasons=("Ignores :",),
        values=(("colon_pause_s", -1),),
        rules=(("colon_pause_s", 0.05, -0.01),),
    ),
    "ignores_question": dict(
        label="Ignores ?",
        reasons=("Ignores ?",),
        values=(("question_pause_s", -1),),
        rules=(("question_pause_s", 0.035, -0.01),),
    ),
    "ignores_exclamation": dict(
        label="Ignores !",
        reasons=("Ignores !",),
        values=(("exclamation_pause_s", -1),),
        rules=(("exclamation_pause_s", 0.035, -0.01),),
    ),
    "too_quiet": dict(
        label="Too quiet",
        reasons=("Too quiet",),
        values=(("loudness_lufs", -1),),
        rules=(("loudness_lufs", -32.0, -1.2),),
    ),
    "too_loud": dict(
        label="Too loud",
        reasons=("Too loud",),
        values=(("loudness_lufs", 1), ("clipping_ratio", 1)),
        rules=(("loudness_lufs", -12.6, 0.4),),
    ),
    "uneven_loudness": dict(
        label="Uneven loudness",
        reasons=("Uneven loudness",),
        values=(("loudness_step", 1), ("loudness_range", 1)),
        rules=(("loudness_step", 5.8, 0.4),),
    ),
}

# The reasons the rating page offered, by page version: the 8 first ones, then a short-lived
# version that grouped a few reasons per checkbox ("Metallic / robotic"), then one per kind of
# failure, then one per failure of `FAILURES`. A vote's page version comes from the journal of the
# rating server (`ratings.py`).
PAGES = (
    (
        "Artifacts",
        "Poor voice similarity",
        "Mispronunciation",
        "Different accent",
        "Unnatural prosody",
        "Wrong pace",
        "Cut off",
        "Noisy",
    ),
    (
        "Poor voice similarity",
        "Voice changes mid-sample",
        "Style differs from reference",
        "Different accent",
        "Mispronunciation",
        "Lisp / speech defect",
        "Extra words / hallucination",
        "Missing words",
        "Repeated words / stutter",
        "Added filler (uh, yyy)",
        "Cut off",
        "Empty / silence only",
        "Long silence at start or end",
        "Artifacts",
        "Metallic / robotic",
        "Choppy / clicks / glitch",
        "Distortion / clipping",
        "Noisy",
        "Echo / reverb",
        "Different room or mic",
        "Too much breathing",
        "Unnatural prosody",
        "Question not asked",
        "Exclamation not stressed",
        "Flat / monotone",
        "Too expressive",
        "Ends as if continuing",
        "Wrong pace",
        "Odd pauses",
        "Ignores … or punctuation",
        "Uneven tempo / speeds up",
        "Too quiet / loud / uneven",
    ),
    (
        "Poor voice similarity",
        "Voice changes mid-sample",
        "Style differs from reference",
        "Different accent",
        "Mispronunciation",
        "Lisp",
        "Speech defect",
        "Extra words",
        "Hallucination",
        "Missing words",
        "Repeated words",
        "Stutter",
        "Added filler (uh, yyy)",
        "Cut off",
        "No speech",
        "Long silence at start",
        "Long silence at end",
        "Artifacts",
        "Metallic",
        "Robotic",
        "Choppy",
        "Clicks",
        "Glitch",
        "Distortion",
        "Clipping",
        "Noisy",
        "Echo",
        "Reverb",
        "Different room",
        "Different mic",
        "Too much breathing",
        "Unnatural prosody",
        "Question not asked",
        "Exclamation not stressed",
        "Flat",
        "Monotone",
        "Too expressive",
        "Ends as if continuing",
        "Too fast",
        "Too slow",
        "Odd pauses",
        "Ignores …",
        "Ignores punctuation",
        "Uneven tempo",
        "Speeds up",
        "Slows down",
        "Too quiet",
        "Too loud",
        "Uneven loudness",
    ),
    tuple(spec["reasons"][0] for spec in FAILURES.values()),
)
# Reasons that stand for several failures: a vote ticking one says one of them, not which.
PUNCTUATION = ("ignores_comma", "ignores_period", "ignores_colon", "ignores_question", "ignores_exclamation")
SHARED = {
    "Artifacts": ("metallic", "glitch", "clipping"),
    "Wrong pace": ("too_fast", "too_slow", "uneven_tempo"),
    "Long silence at start or end": ("lead_silence", "trail_silence"),
    "Distortion / clipping": ("glitch", "clipping"),
    "Ignores … or punctuation": ("ignores_ellipsis", *PUNCTUATION),
    "Ignores punctuation": PUNCTUATION,
    "Too quiet / loud / uneven": ("too_quiet", "too_loud", "uneven_loudness"),
}
FIRST_PAGE = {
    "Artifacts": ("metallic", "glitch", "clipping", "breathing"),
    "Noisy": ("noise", "echo", "different_room"),
    "Cut off": ("cut_off", "no_speech", "lead_silence", "trail_silence", "missing_words"),
    "Unnatural prosody": (
        "unnatural_prosody",
        "flat",
        "question",
        "exclamation",
        "too_expressive",
        "continuing",
        "odd_pauses",
    ),
    "Mispronunciation": (
        "mispronunciation",
        "speech_defect",
        "different_accent",
        "extra_words",
        "missing_words",
    ),
}
REASONS = {reason: (name,) for name, spec in FAILURES.items() for reason in spec["reasons"]} | SHARED


def reason_failures(reason: str, page: int) -> tuple[str, ...]:
    """The failures a reason ticked on a page version may stand for; none for a reason no failure covers."""
    if page == 0 and reason in FIRST_PAGE:
        return FIRST_PAGE[reason]
    return REASONS.get(reason, ())


# Words of listeners' notes that name a failure, for rejections that tick no reason.
NOTE_WORDS = {
    "voice_similarity": ("inny głos", "different voice", "voice similarity", "głos średnio", "cousin of"),
    "different_accent": ("akcent", "accent", "kuzyn", "cousin", "indian", "british"),
    "mispronunciation": ("wymow", "wymawia", "pronoun"),
    "speech_defect": ("sepleni", "lisp"),
    "extra_words": ("hallucin", "additional words", "extra word", "not even words"),
    "missing_words": ("skipped", "removes words", "missing words"),
    "repeated_words": ("repeats", "stutter"),
    "cut_off": ("obcię", "obcina", "obciął", "cut off", "cuts"),
    "lead_silence": ("too long start",),
    "no_speech": ("blank", "empty"),
    "metallic": ("metal", "robot", "etallic"),
    "glitch": ("artefakt", "artifact", "choppy", "strzelanie", "glitch", "click", "zacięła"),
    "clipping": ("przester", "clipping"),
    "noise": ("noise", "noisy", "szum", "background", "ambience", "office"),
    "echo": ("echo", "reverb"),
    "different_room": ("setting", "microphone"),
    "breathing": ("breath", "oddech", "inhalation", "asthma"),
    "unnatural_prosody": ("intonac", "intonation"),
    "question": ("pytani", "question"),
    "exclamation": ("wykrzyk", "exclamation"),
    "flat": ("monoton", "flat", "płasko", "stoic", "boring"),
    "continuing": ("keep going", "keep talking"),
    "too_expressive": ("too expressive", "theatrical", "expresssive"),
    "too_fast": ("szybko", "fast", "eager"),
    "too_slow": ("wolno", "slow"),
    "odd_pauses": ("pauz", "pause", "spacing", "przerw", "stops"),
    "uneven_tempo": ("tempo", "speeding"),
    "too_quiet": ("quiet", "cicho"),
    "too_loud": ("too loud", "głośno"),
    "uneven_loudness": ("volume",),
}


def note_failures(note: str) -> tuple[str, ...]:
    text = note.casefold()
    return tuple(name for name, words in NOTE_WORDS.items() if any(word in text for word in words))


# ---------------------------------------------------------------------------------------------
# Detection


def _get(value, *path):
    for key in path:
        if value is None:
            return None
        value = (value if isinstance(value, dict) else vars(value)).get(key)
    return value


def _cosines(windows, reference):
    if not windows or not reference:
        return None
    vectors = np.array([_get(w, "embedding") for w in windows], dtype=np.float64)
    ref = np.asarray(reference, dtype=np.float64)
    return vectors @ ref / (np.linalg.norm(vectors, axis=1) * np.linalg.norm(ref) + 1e-12)


WINDOW_S = 3.0  # the speaker models' windows
SPEECH_SHARE = 0.6  # a window counts when at least this share of it is speech


def speech_windows(windows, vad):
    """The speaker windows that are mostly speech by the VAD; all of them when it has no answer."""
    windows = windows or []
    if _get(vad, "status") != "ok":
        return windows
    voiced, hop = np.asarray(_get(vad, "speech")) > 0.5, _get(vad, "hop_s")

    def share(start):
        part = voiced[int(start / hop) : int((start + WINDOW_S) / hop)]
        return part.mean() if len(part) else 0.0

    return [w for w in windows if share(_get(w, "start_s")) >= SPEECH_SHARE]


def _similarity(windows, reference):
    """Cosine to `reference` of the mean of the windows' unit embeddings."""
    vectors = np.array([_get(w, "embedding") for w in windows], dtype=np.float64)
    mean = (vectors / (np.linalg.norm(vectors, axis=1, keepdims=True) + 1e-12)).mean(0)
    ref = np.asarray(reference, dtype=np.float64)
    return float(mean @ ref / (np.linalg.norm(mean) * np.linalg.norm(ref) + 1e-12))


def _window_stats(cosines, starts):
    """(min, spread, slope per 10 s) of window cosines."""
    if cosines is None or not len(cosines):
        return None, None, None
    slope = float(np.polyfit(starts, cosines, 1)[0] * 10) if len(cosines) >= 3 else None
    return float(cosines.min()), float(cosines.std()), slope


def loudness(x, voiced, hop_s):
    """(integrated loudness LUFS, loudness range LU) per ITU-R BS.1770 of the K-weighted samples `x`,
    over the blocks centred on speech (`voiced`, one flag per `hop_s` step) only."""

    def blocks(seconds, hop):
        size, step = int(seconds * RATE), int(hop * RATE)
        if len(x) < size:
            return np.array([])
        starts = np.arange(0, len(x) - size + 1, step)
        centres = np.minimum(((starts + size / 2) / RATE / hop_s).astype(int), len(voiced) - 1)
        starts = starts[np.asarray(voiced, bool)[centres]]
        if not len(starts):
            return np.array([])
        power = np.array([np.mean(x[s : s + size] ** 2) for s in starts])
        return -0.691 + 10 * np.log10(power + 1e-12)

    def gated(levels, relative):
        levels = levels[levels > -70]
        if not len(levels):
            return levels
        integrated = -0.691 + 10 * np.log10(np.mean(10 ** ((levels + 0.691) / 10)))
        return levels[levels > integrated + relative]

    momentary = gated(blocks(0.4, 0.1), -10)
    integrated = (
        float(-0.691 + 10 * np.log10(np.mean(10 ** ((momentary + 0.691) / 10)))) if len(momentary) else None
    )
    short = gated(blocks(3.0, 1.0), -20)
    spread = float(np.percentile(short, 95) - np.percentile(short, 10)) if len(short) >= 2 else None
    return integrated, spread


def signal_values(samples, voiced, hop_s, f0_hz, f0_hop_s):
    """Timbre and room of the audio from the VAD's speech steps (`voiced`): the level of the last speech
    steps against the speech, how far the level falls in the 4 steps after speech stops (the median
    over the stops), spectral flatness of speech (250 Hz to 4 kHz) and harmonicity of voiced frames."""
    out = {}
    hop = int(round(hop_s * RATE))
    steps = len(voiced)
    frames = np.lib.stride_tricks.sliding_window_view(
        np.pad(samples, (0, max(0, steps * hop - len(samples)))), hop
    )[::hop][:steps]
    if not voiced.any():
        return out
    level_db = 10 * np.log10(np.mean(frames.astype(np.float64) ** 2, axis=1) + 1e-10)
    first, last = int(np.argmax(voiced)), int(steps - 1 - np.argmax(voiced[::-1]))
    out["end_energy_db"] = float(
        level_db[max(first, last - 1) : last + 1].mean() - np.median(level_db[voiced])
    )
    tails = [
        float(level_db[i + 1 : i + 5].mean() - level_db[i])
        for i in range(first, last)
        if voiced[i] and not voiced[i + 1] and i + 5 <= steps
    ]
    if tails:
        out["reverb_tail_db"] = float(np.median(tails))
    spoken = frames[voiced]
    if len(spoken) >= 3:
        spectrum = np.abs(np.fft.rfft(spoken * np.hanning(hop), axis=1)) ** 2 + 1e-12
        hz = np.fft.rfftfreq(hop, 1 / RATE)
        band = spectrum[:, (hz >= 250) & (hz <= 4000)]
        out["spectral_flatness"] = float(np.median(np.exp(np.log(band).mean(1)) / band.mean(1)))
    pitch = np.array([v if v else np.nan for v in (f0_hz or [])], dtype=np.float64)
    good = np.flatnonzero(np.isfinite(pitch) & (pitch > 50) & (pitch < 600))
    if len(good) >= 5:
        centers = (good * f0_hop_s * RATE).astype(int)
        lags = np.round(RATE / pitch[good]).astype(int)
        width = 640
        padded = np.pad(samples, (width, width + 400))
        base = centers[:, None] + np.arange(width)[None, :]
        a, b = padded[base], padded[base + lags[:, None]]
        r = np.clip((a * b).sum(1) / np.sqrt((a * a).sum(1) * (b * b).sum(1) + 1e-12), 1e-4, 0.9999)
        out["harmonicity_db"] = float(np.median(10 * np.log10(r / (1 - r))))
    return out


def words_of(text):
    return len(tokens(text or ""))


def _events(scores, labels):
    """Per window, the highest score of any of `labels`."""
    if _get(scores, "status") != "ok":
        return None
    windows = {}
    for e in _get(scores, "events") or []:
        if _get(e, "label") in labels:
            key = _get(e, "start_s")
            windows[key] = max(windows.get(key, 0.0), _get(e, "score"))
    return np.array(list(windows.values())) if windows else None


# A take whose transcript is this far from the text is garbled: its delivery cannot be compared with
# the reference's, and a speech defect cannot be heard in it.
GARBLED_CER = 0.5
GARBLED_WER = 0.5


def judgeable(asr, words, speech_s, least_words, least_speech_s=0.0):
    """Whether a listener can judge how a take is said: the ASR heard `least_words` words or more,
    mostly as written (WER below GARBLED_WER), over `least_speech_s` of speech or more. A broken,
    empty or garbled take belongs to no_speech, mispronunciation or voice_similarity instead."""
    wer = _get(asr, "wer")
    return (
        len(words) >= least_words
        and wer is not None
        and wer < GARBLED_WER
        and (speech_s or 0.0) >= least_speech_s
    )


def detect(
    text: str,
    language: str,
    generated,
    signal,
    asr,
    features,
    pronunciation,
    utmos,
    nisqa,
    events,
    voice,
    own_similarity,
    speaker_embeddings,
    vad,
    ecapa,
    failure_events,
    consistency,
    consensus,
    reference,
    emotion,
    reference_emotion,
    speaker_windows,
) -> Detections:
    d = Detections()
    if _get(generated, "status") != "ok":
        return d
    # Voice
    if _get(speaker_windows, "status") == "ok":
        size = (_get(speaker_windows, "window_s"), _get(speaker_windows, "step_s"))
        for name, found in (("voice_change", voice_change), ("voice_drift", voice_drift)):
            setattr(d, name, (found(_get(speaker_windows, "embeddings"), *size) or (None,))[0])
    windows = speech_windows(_get(speaker_embeddings, "windows"), vad)
    embedding = _get(speaker_embeddings, "reference")
    whole = _get(voice, "voice_similarity") if _get(voice, "voice_similarity") is not None else own_similarity
    d.ws_similarity = _similarity(windows, embedding) if windows and embedding else whole
    d.ws_window_min, d.ws_window_spread, d.ws_window_slope = _window_stats(
        _cosines(windows, embedding), np.array([_get(w, "start_s") for w in windows])
    )
    if _get(ecapa, "status") == "ok":
        embedding = _get(ecapa, "reference")
        windows = speech_windows(_get(ecapa, "windows"), vad)
        if embedding:
            d.ec_similarity = (
                _similarity(windows, embedding)
                if windows
                else float(np.dot(_get(ecapa, "embedding"), embedding) / (np.linalg.norm(embedding) + 1e-12))
            )
        d.ec_window_min, d.ec_window_spread, d.ec_window_slope = _window_stats(
            _cosines(windows, embedding), np.array([_get(w, "start_s") for w in windows])
        )
    d.repeat_similarity = _get(consistency, "minimum_similarity")
    d.repeat_intonation = _get(consistency, "intonation_rms")
    # Timbre, room and noise of the models
    d.utmos = _get(utmos, "utmosv2")
    if _get(nisqa, "status") == "ok":
        d.nisqa_mos, d.nisqa_coloration = _get(nisqa, "mos"), _get(nisqa, "coloration")
        d.nisqa_noisiness = _get(nisqa, "noisiness")
    d.clipping_ratio = _get(generated, "clipping_ratio")
    d.vocalization = _get(events, "vocalization_score")
    for name, labels in (
        ("synthesizer", {"Speech synthesizer"}),
        ("echo", {"Echo", "Reverberation"}),
        ("room", {"Inside, small room", "Inside, large room or hall"}),
        ("breathing", {"Breathing", "Gasp"}),
        (
            "noise",
            {"Noise", "White noise", "Pink noise", "Static", "Mains hum", "Hum", "Environmental noise"},
        ),
    ):
        scores = _events(failure_events, labels)
        if scores is not None:
            setattr(d, name, float(scores.max()))
            if name == "breathing":
                d.breathing_mean = float(scores.mean())
    # Prosody of the stored features
    for e in _get(features, "marked_endings") or []:
        if _get(e, "kind") == "exclamation":
            for name, key in (("exclamation_energy", "energy_delta"), ("exclamation_range", "pitch_range")):
                value = _get(e, key)
                if value is not None and (getattr(d, name) is None or value < getattr(d, name)):
                    setattr(d, name, value)
    d.pitch_range = _get(features, "pitch_range")
    profile = _get(features, "intonation_profile")
    d.contour_spread = contour_spread(profile)
    d.contour_agreement = contour_agreement(profile, _get(consensus, "contour"))
    words = (
        [w if isinstance(w, dict) else vars(w) for w in _get(asr, "words") or []]
        if _get(asr, "status") == "ok"
        else []
    )
    for name, value in emotion_values(text, words, emotion, reference_emotion).items():
        setattr(d, name, value)
    pitch, f0_hop = _get(signal, "f0_hz") or [], _get(signal, "hop_s") or 0.0125
    if words and text.rstrip().endswith(".") and pitch:
        end = words[-1]["end"]
        track = np.array([v if v else np.nan for v in pitch], dtype=np.float64)

        def median(a, b):
            part = track[max(0, int(a / f0_hop)) : max(0, int(b / f0_hop))]
            part = part[np.isfinite(part)]
            return float(np.median(12 * np.log2(part))) if len(part) >= 3 else None

        early, late = median(end - 0.5, end - 0.15), median(end - 0.15, end)
        d.statement_end_rise = late - early if early is not None and late is not None else None
    acoustic_energy = _get(signal, "energy_db")
    voiced_energy = [e for e, p in zip(acoustic_energy or [], pitch, strict=False) if p]
    d.energy_spread_db = float(np.std(voiced_energy)) if len(voiced_energy) >= 5 else None
    if _get(vad, "status") != "ok":
        return d
    # The audio: words, timing, artifacts, room, breath, loudness and pitch
    native, rate = load_audio(_get(generated, "audio"))
    samples = resample(native, rate, RATE)
    duration = len(samples) / RATE
    speech, hop_s = np.asarray(_get(vad, "speech")) > 0.5, _get(vad, "hop_s")
    clipping = clipping_values(native, rate)
    d.clipped_share_1s, d.near_peak_share_1s = clipping["clipped_share_1s"], clipping["near_peak_share_1s"]
    if _get(asr, "status") == "ok":
        values = word_values(text, words, vad, samples, pronunciation, language)
        for name, value in values.items():
            setattr(d, name, value)
        hypothesis = (_get(asr, "normalized_hypothesis") or "").split()
        d.fillers = float(sum(w in FILLERS for w in hypothesis))
        if "extra_speech_s" in values:
            d.end_missing_words = float(
                sum(
                    len(_get(m, "missing") or [])
                    for m in _get(asr, "word_marks") or []
                    if _get(m, "word") >= len(hypothesis)
                )
            )
    else:
        d.speech_s = float(speech.sum() * hop_s)
        d.spoken_s = float(sum(b - a for a, b in audible_runs(samples, vad)))
    for name, value in timing_values(energy(samples), text, language, words, duration).items():
        setattr(d, name, value)
    for name, value in glitches(samples, speech, hop_s, words)[0].items():
        setattr(d, name, value)
    for name, value in signal_values(samples, speech, hop_s, pitch, f0_hop).items():
        setattr(d, name, value)
    weighted = k_weighted(samples)
    d.loudness_lufs, d.loudness_range = loudness(weighted, speech, hop_s)
    d.loudness_step = loudness_step(k_power(weighted), speech, hop_s)
    level_db = energy_db(samples)
    frames = speech_frames(_get(vad, "speech"), hop_s, len(level_db))
    d.noise_band_snr_db = band_snr(samples, level_db, frames)
    found = breaths(samples, level_db, frames, words)
    d.breath_s_per_min = 60 * sum(b - a for a, b, _ in found) / max(frames.sum() * 0.01, 1.0)
    d.breath_db = max((db for _, _, db in found), default=None)
    st = semitones(pitch, f0_hop, words)
    d.question_rise = question_rise(text, words, st, f0_hop)
    reference_spread = _get(reference, "pitch_spread")
    spread = pitch_spread(st)
    if spread is not None and reference_spread is not None:
        d.pitch_ratio = spread / max(reference_spread, 0.5)
    if reference is not None:
        intelligible = bool(words) and (_get(asr, "cer") or 0.0) <= GARBLED_CER
        for name, value in compared(room(samples, pitch, f0_hop), reference).items():
            if intelligible or name.startswith("room_"):
                setattr(d, name, value)
        if intelligible and d.pitch_ratio is not None:
            d.style_range_change = abs(math.log2(max(spread, 0.5) / max(reference_spread, 0.5)))
        if judgeable(asr, words, d.speech_s, 2):
            d.style_distance = style_distance({k: getattr(d, k) for k in STYLE_P90["long"]}, words_of(text))
    if spread is not None and np.isfinite(st).sum() >= 20 and judgeable(asr, words, d.speech_s, 4):
        d.pitch_spread_st = spread
    if not judgeable(asr, words, d.speech_s, 3, 1.5):
        d.accent_swaps = d.accent_swap_phones = d.accent_swap_rate = None
    cut_off = bool(d.end_missing_words) or (bool(words) and duration - words[-1]["end"] < 0.05)
    if (
        _get(asr, "wer") is None
        or _get(asr, "wer") >= GARBLED_WER
        or cut_off
        or (d.spoken_s or 0.0) < NO_SPEECH_S
        or _get(pronunciation, "status") != "ok"
    ):
        return d
    scored = [_get(w, "score") for w in _get(pronunciation, "words") or [] if _get(w, "score") is not None]
    if scored:
        d.low_pronunciation_share = float(np.mean(np.array(scored) < -2))
        d.pronunciation_mean = float(np.mean(scored))
    d.phone_error_rate = phone_error_rate(pronunciation)
    if reference is not None:
        voice = {name: _get(reference, name) for name in ("sibilant_hz", "other_hz", "other_edge_hz")}
        for name, value in sibilant_values(sibilance(samples), voice).items():
            setattr(d, name, value)
    return d


def detect_batch(
    text: list[str],
    language: list[str],
    generated: list,
    signal: list,
    asr: list,
    features: list,
    pronunciation: list,
    utmos: list,
    nisqa: list,
    events: list,
    voice: list,
    own_similarity: list[float | None],
    speaker_embeddings: list,
    vad: list,
    ecapa: list,
    failure_events: list,
    consistency: list,
    consensus: list,
    reference: list[Room | None],
    emotion: list,
    reference_emotion: list,
    speaker_windows: list,
) -> list[Detections]:
    columns = dict(locals())
    return [detect(**{name: values[i] for name, values in columns.items()}) for i in range(len(text))]


def reference_rooms(generated: list, signal: list) -> list[Room]:
    """The room and delivery of each voice's reference recording, what its takes are compared with."""
    return [
        room(load_audio(_get(g, "audio"), RATE)[0], _get(s, "f0_hz"), _get(s, "hop_s") or 0.0125)
        if _get(g, "status") == "ok"
        else Room()
        for g, s in zip(generated, signal, strict=True)
    ]


# ---------------------------------------------------------------------------------------------
# Calibration


@dataclass
class ValueWeight:
    value: str
    sign: int
    weight: float


@dataclass
class FailureWeights:
    """A failure's detector: score = sigmoid(bias + sum of weight * sign * standardized value).
    `fitted` is False for a failure no train vote could name: its weights are then the prior, every
    value counting equally."""

    failure: str
    bias: float
    values: list[ValueWeight]
    fitted: bool


@dataclass
class ThresholdPoint:
    """Valid votes at one threshold: the share of the takes named with this failure that score above
    it (recall), and the share of takes above it that were named with it (precision)."""

    threshold: float
    recall: float | None
    precision: float | None


@dataclass
class FailureReport:
    """On the valid models, how well a failure's score separates the takes a listener rejected
    naming it alone from the kept ones (`auc_kept`) and from the ones rejected for other failures
    (`auc_others`). `named` counts the votes that name it alone, `shared` the ones that tick a
    reason standing for it and others."""

    failure: str
    named: int
    shared: int
    auc_kept: float | None
    auc_others: float | None
    curve: list[ThresholdPoint]


@dataclass
class ReasonReport:
    """On the valid models, how well the highest score of a reason's failures separates the takes
    rejected with that reason from the kept ones."""

    reason: str
    page: int
    failures: list[str]
    votes: int
    auc_kept: float | None


@dataclass
class FailureCalibration:
    failures: list[FailureWeights]
    report: list[FailureReport]
    reasons: list[ReasonReport]
    regularization: float
    valid_models: list[str]


VALID_SHARE = 0.3
OTHERS_WEIGHT = 0.3  # a take rejected for another failure: a listener may leave a smaller one unnamed
PRIOR_BIAS = -1.5
# Every value keeps at least this share of 1/sqrt(its failure's values) as its weight: a failure the
# votes cannot tell apart from others still orders takes by what it measures.
WEIGHT_FLOOR = 0.4
REGULARIZATION = (0.003, 0.03, 0.3)
THRESHOLDS = (0.1, 0.2, 0.3, 0.4, 0.5, 0.6, 0.7, 0.8, 0.9)


def is_valid(model: str) -> bool:
    """A model's fixed split: the valid models are about `VALID_SHARE` of them, by the hash of the name."""
    return int(hashlib.sha256(model.encode()).hexdigest()[:8], 16) % 1000 < VALID_SHARE * 1000


def standardized(means, spreads, d) -> np.ndarray:
    """A take's detector values as standard scores within its voice group (`failure_scales`), NaN where
    unmeasured, within ±6."""
    out = np.full(len(FEATURES), np.nan)
    if means is None:
        return out
    for i, name in enumerate(FEATURES):
        value, mean, spread = _get(d, name), means[i], spreads[i]
        if value is not None and mean is not None and spread and math.isfinite(value):
            out[i] = max(-6.0, min(6.0, (value - mean) / spread))
    return out


_INDEX = {name: i for i, name in enumerate(FEATURES)}
# (failure index, feature index, sign) of every weight
_DESIGN = [
    (f, _INDEX[value], sign) for f, spec in enumerate(FAILURES.values()) for value, sign in spec["values"]
]
_FLOOR = np.array(
    [WEIGHT_FLOOR / math.sqrt(len(list(FAILURES.values())[f]["values"])) for f, _, _ in _DESIGN]
)


def _auc(scores, labels):
    scores, labels = np.asarray(scores, float), np.asarray(labels, bool)
    if labels.all() or not labels.any():
        return None
    order = scores.argsort().argsort() + 1
    positives = labels.sum()
    return float(
        (order[labels].sum() - positives * (positives + 1) / 2) / (positives * (len(labels) - positives))
    )


class _Model:
    """Every failure's logit from standardized values: a bias and a non-negative weight per value."""

    def __init__(self):
        import torch

        self.failure_of = torch.tensor([f for f, _, _ in _DESIGN])
        self.feature_of = torch.tensor([i for _, i, _ in _DESIGN])
        self.sign = torch.tensor([float(s) for _, _, s in _DESIGN])
        self.raw = torch.full((len(_DESIGN),), -2.0, requires_grad=True)
        self.bias = torch.full((len(FAILURES),), -3.0, requires_grad=True)

    def weights(self):
        import torch

        return torch.nn.functional.softplus(self.raw) + torch.tensor(_FLOOR, dtype=torch.float32)

    def logits(self, x):
        import torch

        terms = x[:, self.feature_of] * self.sign * self.weights()
        return torch.zeros(len(x), len(FAILURES)).index_add_(1, self.failure_of, terms) + self.bias

    def loss(self, x, ticks, tick_vote, negatives, regularization):
        """Negative log-likelihood per vote plus the penalty. `ticks` is ticked reasons x failures,
        1 where the reason stands for the failure: at least one of them is heard. `negatives` is
        votes x failures, the weight of a failure being absent."""
        import torch
        from torch.nn.functional import logsigmoid

        absent = logsigmoid(-self.logits(x))
        none_heard = (absent[tick_vote] * ticks).sum(1).clamp(max=-1e-6)
        ll = torch.log(-torch.expm1(none_heard)).sum() + (absent * negatives).sum()
        return -ll / len(x) + regularization * (self.weights() ** 2).sum() / len(x)


def _fit(data, regularization, steps=400):
    import torch

    model = _Model()
    optimizer = torch.optim.Adam([model.raw, model.bias], lr=0.05)
    for _ in range(steps):
        optimizer.zero_grad()
        model.loss(**data, regularization=regularization).backward()
        optimizer.step()
    return model


def calibrate(
    take: list[str],
    model: list[str],
    group: list[str],
    detections: list[Detections],
    scale_group: list[str],
    scale_means: list[list[float | None]],
    scale_spreads: list[list[float | None]],
    vote_take: list[str],
    vote_verdict: list[str],
    vote_reasons: list[list[str] | None],
    vote_note: list[str | None],
    vote_page: list[int],
    check_take: list[str],
    check_failure: list[str],
    check_vote: list[int],
) -> FailureCalibration:
    """Fits every failure's detector on the votes of the train models.

    A ticked reason says at least one of the failures it stands for is heard. A kept take has none
    of them. A take rejected for some failures counts against the other failures its page offered
    with weight `OTHERS_WEIGHT` only: a listener names the worst failures and often leaves out a
    smaller one. A vote on one failure's takes (`check_votes`) says it is heard (-1) or not (1), and
    nothing of the others; 0, on the edge, is left out."""
    import torch

    threads = torch.get_num_threads()
    torch.set_num_threads(1)  # the tensors are small: one thread is 10x faster than six that contend
    torch.manual_seed(0)
    try:
        return _calibrate(
            take,
            model,
            group,
            detections,
            scale_group,
            scale_means,
            scale_spreads,
            vote_take,
            vote_verdict,
            vote_reasons,
            vote_note,
            vote_page,
            check_take,
            check_failure,
            check_vote,
        )
    finally:
        torch.set_num_threads(threads)


def _calibrate(
    take,
    model,
    group,
    detections,
    scale_group,
    scale_means,
    scale_spreads,
    vote_take,
    vote_verdict,
    vote_reasons,
    vote_note,
    vote_page,
    check_take,
    check_failure,
    check_vote,
):
    import torch

    by_group = dict(zip(scale_group, zip(scale_means, scale_spreads, strict=True), strict=True))
    row = {t: i for i, t in enumerate(take)}
    votes = [v for v, t in enumerate(vote_take) if t in row]
    if not votes:
        raise ValueError("No vote matches a take")
    index = {name: f for f, name in enumerate(FAILURES)}

    def _standard(t):
        return standardized(*by_group.get(group[row[t]], (None, None)), detections[row[t]])

    x = np.nan_to_num(np.stack([_standard(vote_take[v]) for v in votes])).astype(np.float32)
    rejected = np.array([vote_verdict[v] == "x" for v in votes])
    vote_model = np.array([model[row[vote_take[v]]] for v in votes])
    valid = np.array([is_valid(m) for m in vote_model])
    # The reasons each vote ticks, as the failures each stands for; a note stands in for no reason.
    ticked = []
    for v in votes:
        stands = [(r, reason_failures(r, vote_page[v])) for r in vote_reasons[v] or []]
        stands = [(r, f) for r, f in stands if f]
        if not stands and vote_verdict[v] == "x" and vote_note[v]:
            stands = [(f, (f,)) for f in note_failures(vote_note[v])]
        ticked.append(stands if vote_verdict[v] == "x" else [])
    tick_vote, tick_rows = [], []
    negatives = np.zeros((len(votes), len(FAILURES)), np.float32)
    for j, v in enumerate(votes):
        for _, members in ticked[j]:
            tick_vote.append(j)
            tick_rows.append(np.isin(np.arange(len(FAILURES)), [index[f] for f in members]))
        if not rejected[j]:
            negatives[j] = 1.0
        elif ticked[j]:
            offered = {f for r in PAGES[vote_page[v]] for f in reason_failures(r, vote_page[v])}
            heard = {f for _, members in ticked[j] for f in members}
            for f in offered - heard:
                negatives[j, index[f]] = OTHERS_WEIGHT
    # Votes on one failure's takes fit like the pair votes; the reports below stay on the pair votes.
    pairs = len(votes)
    checks = [
        k
        for k, (t, f, v) in enumerate(zip(check_take, check_failure, check_vote, strict=True))
        if t in row and f in index and v != 0
    ]
    if checks:
        x = np.concatenate(
            [x, np.nan_to_num(np.stack([_standard(check_take[k]) for k in checks])).astype(np.float32)]
        )
    for j, k in enumerate(checks, pairs):
        if check_vote[k] == -1:
            tick_vote.append(j)
            tick_rows.append(np.arange(len(FAILURES)) == index[check_failure[k]])
    negatives = np.concatenate([negatives, np.zeros((len(checks), len(FAILURES)), np.float32)])
    for j, k in enumerate(checks, pairs):
        if check_vote[k] == 1:
            negatives[j, index[check_failure[k]]] = 1.0
    vote_model = np.concatenate([vote_model, [model[row[check_take[k]]] for k in checks]]).astype(str)
    valid = np.array([is_valid(m) for m in vote_model])
    tick_vote = np.array(tick_vote, int)
    ticks = np.array(tick_rows, np.float32).reshape(-1, len(FAILURES))

    def subset(mask):
        keep = np.flatnonzero(mask)
        position = np.full(len(x), -1)
        position[keep] = np.arange(len(keep))
        chosen = mask[tick_vote]
        return dict(
            x=torch.tensor(x[keep]),
            ticks=torch.tensor(ticks[chosen]),
            tick_vote=torch.tensor(position[tick_vote[chosen]]),
            negatives=torch.tensor(negatives[keep]),
        )

    # The penalty: the one whose fits on two thirds of the train models predict the votes of the
    # other third best.
    folds = {m: k % 3 for k, m in enumerate(sorted(set(vote_model[~valid])))}
    fold = np.array([folds.get(m, -1) for m in vote_model])
    losses = {}
    for regularization in REGULARIZATION:
        losses[regularization] = 0.0
        for k in range(3):
            held = ~valid & (fold == k)
            fitted = _fit(subset(~valid & (fold != k)), regularization)
            with torch.no_grad():
                losses[regularization] += float(fitted.loss(**subset(held), regularization=0.0)) * int(
                    held.sum()
                )
    regularization = min(losses, key=losses.get)
    fitted = _fit(subset(~valid), regularization)
    heard = np.zeros(len(FAILURES), bool)
    heard[ticks[~valid[tick_vote]].any(0)] = True
    with torch.no_grad():
        weights = fitted.weights().numpy().copy()
        biases = fitted.bias.detach().numpy().copy()
    failures = []
    for f, name in enumerate(FAILURES):
        mine = [k for k, (ff, _, _) in enumerate(_DESIGN) if ff == f]
        if not heard[f]:
            weights[mine] = 1 / math.sqrt(len(mine))
            biases[f] = PRIOR_BIAS
        failures.append(
            FailureWeights(
                name,
                float(biases[f]),
                [ValueWeight(FEATURES[_DESIGN[k][1]], _DESIGN[k][2], float(weights[k])) for k in mine],
                bool(heard[f]),
            )
        )
    x, valid, negatives = x[:pairs], valid[:pairs], negatives[:pairs]
    logits = biases + np.zeros((pairs, 1))
    for k, (f, i, sign) in enumerate(_DESIGN):
        logits[:, f] += weights[k] * sign * x[:, i]
    scores = 1 / (1 + np.exp(-logits))
    report = []
    for f, name in enumerate(FAILURES):
        alone = np.array([any(members == (name,) for _, members in t) for t in ticked])
        shared = np.array([any(name in members and len(members) > 1 for _, members in t) for t in ticked])
        others = rejected & ~alone & ~shared & (negatives[:, f] > 0)
        kept = ~rejected
        curve = []
        for t in THRESHOLDS:
            above = valid & (alone | kept) & (scores[:, f] >= t)
            curve.append(
                ThresholdPoint(
                    t,
                    float((above & alone).sum() / (valid & alone).sum()) if (valid & alone).any() else None,
                    float((above & alone).sum() / above.sum()) if above.any() else None,
                )
            )
        report.append(
            FailureReport(
                name,
                int((valid & alone).sum()),
                int((valid & shared).sum()),
                _auc(scores[valid & (alone | kept), f], alone[valid & (alone | kept)]),
                _auc(scores[valid & (alone | others), f], alone[valid & (alone | others)]),
                curve,
            )
        )
    reasons = []
    for page, offered in enumerate(PAGES):
        for reason in offered:
            members = reason_failures(reason, page)
            if not members:
                continue
            named = (
                np.array([vote_page[v] == page and reason in (vote_reasons[v] or []) for v in votes])
                & rejected
            )
            if not (valid & named).any():
                continue
            best = scores[:, [index[f] for f in members]].max(1)
            chosen = valid & (named | ~rejected)
            reasons.append(
                ReasonReport(
                    reason, page, list(members), int((valid & named).sum()), _auc(best[chosen], named[chosen])
                )
            )
    return FailureCalibration(
        failures, report, reasons, regularization, sorted({m for m in model if is_valid(m)})
    )


# ---------------------------------------------------------------------------------------------
# Score

# A take's score per failure, 0 to 1: how sure the detector is that a listener hears it. None where
# none of the failure's values could be measured (no question to ask, no comma to pause at).
FailureScores = make_dataclass(
    "FailureScores", [(name, float | None, None) for name in FAILURES], module=__name__
)


def score(
    detections: list[Detections],
    status: list[str],
    text: list[str],
    means: list[list[float | None] | None],
    spreads: list[list[float | None] | None],
    calibration: list[FailureCalibration],
) -> list[FailureScores]:
    output = []
    for d, st, tx, m, s, c in zip(detections, status, text, means, spreads, calibration, strict=True):
        if st != "ok":
            output.append(FailureScores())
            continue
        z = standardized(m, s, d)
        words = words_of(tx)
        values = {}
        for w in _get(c, "failures"):
            spec = FAILURES[_get(w, "failure")]
            if "min_words" in spec and (
                words < spec["min_words"] or (_get(d, "spoken_s") or 0.0) < NO_SPEECH_S
            ):
                values[_get(w, "failure")] = None
                continue
            if "rules" in spec:
                logits = [
                    max(-50.0, min(50.0, (_get(d, name) - centre) / scale))
                    for name, centre, scale in spec["rules"]
                    if _get(d, name) is not None
                ]
                values[_get(w, "failure")] = float(1 / (1 + math.exp(-max(logits)))) if logits else None
                continue
            terms = [
                (z[_INDEX[_get(v, "value")]], _get(v, "sign"), _get(v, "weight")) for v in _get(w, "values")
            ]
            if all(math.isnan(t[0]) for t in terms):
                values[_get(w, "failure")] = None
                continue
            logit = _get(w, "bias") + sum(
                wt * sign * value for value, sign, wt in terms if not math.isnan(value)
            )
            values[_get(w, "failure")] = float(1 / (1 + math.exp(-logit)))
        output.append(FailureScores(**values))
    return output


# ---------------------------------------------------------------------------------------------
# Graph

# A take's voice group: its reference voice, or for a built-in voice every built-in voice of its language.
VOICE_GROUP = (
    "CASE WHEN coalesce(s.mode,'clone')='clone' THEN s.speaker ELSE concat('built-in:', s.language) END"
)


def _scales_sql():
    columns = ",".join(
        f'CASE WHEN count(CAST("values".{f} AS DOUBLE))>=3 THEN avg(CAST("values".{f} AS DOUBLE)) END AS m_{f},'
        f'CASE WHEN count(CAST("values".{f} AS DOUBLE))>=3 AND stddev_pop(CAST("values".{f} AS DOUBLE))>1e-9 '
        f'THEN stddev_pop(CAST("values".{f} AS DOUBLE)) END AS s_{f}'
        for f in FEATURES
    )
    means = ",".join(f"m_{f}" for f in FEATURES)
    spreads = ",".join(f"s_{f}" for f in FEATURES)
    return f"""
        SELECT voice_group AS _id, voice_group, make_array({means}) AS means, make_array({spreads}) AS spreads
        FROM (SELECT voice_group,{columns} FROM detections WHERE {POOL_SQL} GROUP BY voice_group)
    """


def failure_graph(p, clips, config: dict):
    """The failure detectors on `clips`, their calibration on the tables `ratings` and `check_votes` and every take's
    score per failure. Returns (the model ops, the logic ops, the targets to run)."""
    import fieldgraph as fg

    from .failure_models import CONFIG, MODELS
    from .models import model_name

    batches = {
        "vad": 256,
        "ecapa": 64,
        "failure_events": 32,
        "emotion": 32,
        "speaker_windows": 32,
    }
    models = {}
    for name, cls in MODELS.items():
        settings = {k: config[k] for k in (*CONFIG[name], "max_audio_s") if k in config}
        models[name] = fg.op(
            cls,
            name=model_name(name, settings),
            init=dict(config=settings),
            batch=fg.Batch(max_items=batches[name], max_wait_ms=200),
        )
    clips["vad"] = models["vad"](clips.value)
    clips["ecapa"] = models["ecapa"](clips.value, clips.reference_audio)
    clips["failure_events"] = models["failure_events"](clips.value)
    clips["emotion"] = models["emotion"](clips.value)
    clips["speaker_windows"] = models["speaker_windows"](clips.value, clips.vad)
    rooms = p.view(
        "reference_rooms",
        """
        SELECT r._id,r.id AS take,r.reference_sha256 AS sha256,r.value AS generated,r.signal,r.emotion FROM clips r
        WHERE r.model='references' OR r.id IN (SELECT reference_take FROM own_references)
        """,
        doc="The reference recordings and built-in reference takes the takes' room and delivery are compared with.",
    )
    room_op = fg.op(reference_rooms, name="reference_rooms", batch=fg.Batch(max_items=8))
    rooms["room"] = room_op(rooms.generated, rooms.signal)
    detections = p.view(
        "detections",
        f"""
        SELECT s._id,s.id AS take,s.model,s.speaker,s.language,{VOICE_GROUP} AS voice_group,s.text,s.value AS generated,
               s.signal,s.asr,s.features,s.pronunciation,s.utmos,s.nisqa,s.events,s.voice,o.similarity AS own_similarity,
               s.speaker_embeddings,s.vad,s.ecapa,s.failure_events,
               r.consistency,k.consensus,coalesce(rc.room,ro.room) AS reference,s.emotion,
               coalesce(rc.emotion,ro.emotion) AS reference_emotion,s.speaker_windows
        FROM clips s
        LEFT JOIN own_references o ON s._id=o._id
        LEFT JOIN repeats r ON s.model=r.model AND s.speaker=r.speaker AND s.case_id=r.case_id
        LEFT JOIN contours k ON s.speaker=k.speaker AND s.case_id=k.case_id
        LEFT JOIN reference_rooms rc ON rc.sha256=s.reference_sha256
        LEFT JOIN reference_rooms ro ON ro.take=o.reference_take
        WHERE s.model <> 'references'
        """,
        doc="Every take's failure detector values (`failures.Detections`).",
    )
    detect_op = fg.op(detect_batch, name="detect_failures", batch=fg.Batch(max_items=32))
    detections["values"] = detect_op(
        detections.text,
        detections.language,
        detections.generated,
        detections.signal,
        detections.asr,
        detections.features,
        detections.pronunciation,
        detections.utmos,
        detections.nisqa,
        detections.events,
        detections.voice,
        detections.own_similarity,
        detections.speaker_embeddings,
        detections.vad,
        detections.ecapa,
        detections.failure_events,
        detections.consistency,
        detections.consensus,
        detections.reference,
        detections.emotion,
        detections.reference_emotion,
        detections.speaker_windows,
    )
    scales = p.view(
        "failure_scales",
        _scales_sql(),
        doc="Mean and spread of every detector value per voice group, over the pool (`criteria.POOL_MODELS`).",
    )
    calibration = p.view(
        "failure_calibration",
        f"""
        SELECT d._id,d.takes,d.models,d.groups,d.detections,
               g.scale_group,g.scale_means,g.scale_spreads,
               v.vote_take,v.vote_verdict,v.vote_reasons,v.vote_note,v.vote_page,
               c.check_take,c.check_failure,c.check_vote
        FROM (SELECT 'all' AS _id,array_agg(take ORDER BY _id) AS takes,array_agg(model ORDER BY _id) AS models,
                     array_agg(voice_group ORDER BY _id) AS groups,
                     array_agg("values" ORDER BY _id) AS detections FROM detections WHERE {POOL_SQL}) d
        JOIN (SELECT 'all' AS _id,array_agg(voice_group ORDER BY _id) AS scale_group,array_agg(means ORDER BY _id) AS scale_means,
                     array_agg(spreads ORDER BY _id) AS scale_spreads FROM failure_scales) g ON d._id=g._id
        JOIN (SELECT 'all' AS _id,array_agg(take ORDER BY _id) AS vote_take,array_agg(verdict ORDER BY _id) AS vote_verdict,array_agg(reasons ORDER BY _id) AS vote_reasons,
                     array_agg(note ORDER BY _id) AS vote_note,array_agg(page ORDER BY _id) AS vote_page FROM ratings) v
             ON d._id=v._id
        JOIN (SELECT 'all' AS _id,array_agg(take ORDER BY _id) AS check_take,array_agg(failure ORDER BY _id) AS check_failure,
                     array_agg(vote ORDER BY _id) AS check_vote FROM check_votes) c ON d._id=c._id
        """,
        doc="Each failure's detector, fitted on the votes of the train models over the pool's detections (`failures.calibrate`).",
    )
    calibrate_op = fg.op(calibrate, name="calibrate_failures")
    calibration["calibration"] = calibrate_op(
        calibration.takes,
        calibration.models,
        calibration.groups,
        calibration.detections,
        calibration.scale_group,
        calibration.scale_means,
        calibration.scale_spreads,
        calibration.vote_take,
        calibration.vote_verdict,
        calibration.vote_reasons,
        calibration.vote_note,
        calibration.vote_page,
        calibration.check_take,
        calibration.check_failure,
        calibration.check_vote,
    )
    scores = p.view(
        "failure_scores",
        """
        SELECT d._id,d.take,d.model,d.speaker,d.language,d.voice_group,d.generated['status'] AS status,d.text,d."values",g.means,g.spreads,
               c.calibration
        FROM detections d LEFT JOIN failure_scales g ON d.voice_group=g.voice_group CROSS JOIN failure_calibration c
        """,
        doc="Every take's 0-1 score per failure (`failures.score`).",
    )
    score_op = fg.op(score, name="score_failures", batch=fg.Batch(max_items=256))
    scores["score"] = score_op(
        scores["values"], scores.status, scores.text, scores.means, scores.spreads, scores.calibration
    )
    columns = [clips[name] for name in MODELS]
    return (
        models,
        [room_op, detect_op, calibrate_op, score_op],
        [*columns, rooms, detections, scales, calibration, scores],
    )
