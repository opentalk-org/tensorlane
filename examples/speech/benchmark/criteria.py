"""Reference-calibrated screening rules. Proxy flags require listening confirmation."""

import difflib
import itertools
import re
import statistics
from dataclasses import asdict, dataclass

import numpy as np

from .audio import load_audio
from .metrics import normalize
from .pronunciation import PronunciationCalibration, PronunciationScore
from .prosody import MarkedEnding, aligned_prosody, local_tempo_ratio
from .types import GeneratedAudio, ScoreRow

LABELS = {
    "wrong_speaker": "Wrong speaker",
    "tempo_changes": "Unjustified tempo changes",
    "skipped_words": "WER / CER",
    "punctuation_ignored": "Comma / period ignored",
    "intonation_ignored": "Basic intonation ignored",
    "hallucinated_vocalizations": "Hallucinated vocalization",
    "inconsistent_generations": "Inconsistent generations (voice, speed, intonation)",
    "bad_speed": "Bad speed (too fast or too slow compared to prompt/text)",
    "mispronunciation": "Mispronunciation",
    "bad_quality": "Muffled / broken / noisy speech",
    "question_exclamation_ignored": "Question / exclamation ignored",
    "not_stopping": "Not stopping / looping",
}
HARD_GATES = {
    "wrong_speaker",
    "tempo_changes",
    "punctuation_ignored",
    "intonation_ignored",
    "hallucinated_vocalizations",
    "inconsistent_generations",
}


@dataclass
class Features:
    deletion_rate: float | None = None
    insertion_rate: float | None = None
    tempo_ratio: float | None = None
    pitch_range: float | None = None
    mark_prominence: float | None = None
    repeated_fraction: float | None = None
    tail_seconds: float | None = None
    spectral_ratio: float | None = None
    word_count: int = 0
    reference_words: int = 0
    marked_endings: list[MarkedEnding] | None = None
    intonation_profile: list[float | None] | None = None
    word_durations: list[float | None] | None = None


def _dict(value):
    return value if isinstance(value, dict) else asdict(value)


class FeatureNode:
    def __call__(self, text: str, generated: GeneratedAudio, acoustic: ScoreRow, asr: ScoreRow) -> Features:
        generated, acoustic, asr = _dict(generated), _dict(acoustic), _dict(asr)
        f = Features()
        if generated["status"] != "ok":
            return f
        expected = normalize(text).split()
        actual = normalize(asr.get("normalized_hypothesis") or asr.get("hypothesis") or "").split()
        f.reference_words = len(expected)
        words = [_dict(w) for w in (asr.get("words") or [])]
        if asr.get("status") == "ok":
            ops = difflib.SequenceMatcher(None, expected, actual, autojunk=False).get_opcodes()
            f.deletion_rate = sum(j - i for op, i, j, _, _ in ops if op == "delete") / max(1, len(expected))
            f.insertion_rate = sum(j - i for op, _, _, i, j in ops if op == "insert") / max(1, len(expected))
            grams = [tuple(actual[i : i + 3]) for i in range(max(0, len(actual) - 2))]
            f.repeated_fraction = 1 - len(set(grams)) / len(grams) if grams else 0.0
            f.word_count = len(actual)
            f.tempo_ratio = local_tempo_ratio(words)
            if words:
                f.tail_seconds = max(0.0, generated["duration_s"] - words[-1]["end"])
        signal, rate = load_audio(generated["audio"], 16000)
        pitch = np.array([v if v and v > 0 else np.nan for v in (acoustic.get("f0_hz") or [])])
        valid = pitch[np.isfinite(pitch)]
        if words:
            aligned = np.zeros(len(pitch), dtype=bool)
            hop = acoustic.get("f0_hop_s") or 0.01
            for w in words:
                aligned[max(0, int(w["start"] / hop)) : min(len(pitch), int(w["end"] / hop))] = True
            pitch[~aligned] = np.nan
            valid = pitch[np.isfinite(pitch)]
        if len(valid) >= 5:
            f.pitch_range = float(np.std(12 * np.log2(valid / np.median(valid))))
        f.marked_endings, f.intonation_profile, f.word_durations = aligned_prosody(
            text, words, acoustic.get("f0_hz") or [], acoustic.get("f0_hop_s") or 0.01, signal, rate
        )
        if len(signal) > 512:
            from scipy.signal import welch

            hz, power = welch(signal, rate, nperseg=512)
            low = power[(hz >= 100) & (hz < 2000)].sum()
            high = power[(hz >= 2000) & (hz < 7900)].sum()
            f.spectral_ratio = float(10 * np.log10((high + 1e-12) / (low + 1e-12)))
        return f


@dataclass
class Criterion:
    name: str
    value: float | None
    lower: float | None
    upper: float | None
    failed: bool | None
    measure: str
    basis: str
    applicability: str = "applicable"


@dataclass
class Limit:
    name: str
    lower: float | None
    upper: float | None


@dataclass
class Baseline:
    wer: float | None
    cer: float | None
    phonemes_per_second: float | None
    utmosv2: float | None
    f0_mean_hz: float | None
    f0_std_hz: float | None
    reference_similarity: float | None
    pitch_range: float | None
    wer_limit: float | None
    spectral_ratio: float | None
    boundary_s: float = 0.0
    unmarked_gap_s: float = 0.0
    comma_pause_s: float = 0.075
    dot_pause_s: float = 0.15


@dataclass
class EventLimit:
    label: str
    upper: float


@dataclass
class Calibration:
    voice: str
    references: int
    limits: list[Limit]
    baseline: Baseline
    status: str = "complete"
    event_limits: list[EventLimit] | None = None


# Below a WeSpeaker cosine of 0.45 to the reference a take is another voice: the lowest tenth of
# the takes of the 27 models benchmarked. A margin under the reference pair's own cosine
# flagged 70% of them.
SPEAKER_FLOOR = 0.45
# UTMOSv2 below 2.0 is flagged whatever the reference scored; between 2.0 and 2.7 only when it
# is also 0.4 below the reference; above 2.7 never.
MOS_FLOOR, MOS_CEILING, MOS_MARGIN = 2.0, 2.7, 0.4
# Two takes of one text and voice differ too much below this cosine or above this aligned
# intonation RMS (semitones): each is the worst tenth of the benchmarked takes.
REPEAT_SPEAKER_FLOOR, REPEAT_INTONATION_LIMIT = 0.67, 4.2
# A contour is the median pitch of each half of each word. One of fewer than 12 values, six
# words, has no melody to judge. A take's contour is flat when it spreads over less than half
# of its reference's, and foreign to its text when its correlation with the contour the other
# models give that text in that voice is under 0.1: the median correlation of the takes of
# the 51 models benchmarked with the contour of another text. That contour needs 8 models.
CONTOUR_POSITIONS, SPREAD_SHARE, AGREEMENT_FLOOR, CONSENSUS_MODELS = 12, 0.5, 0.1, 8
# The models whose takes make every statistic over models: the consensus contour, the failure detectors'
# scales per voice group and their calibration. A fixed pool keeps the scores of every take unchanged when
# a model is added, so only the new model's takes compute: it is measured against the pool.
POOL_MODELS = (
    "audio8-01b",
    "audio8-fast",
    "audio8-mlx",
    "audio8-realistic",
    "auk",
    "auk-flash",
    "auroratts",
    "beetle-224k",
    "beetle-256k",
    "beetle-256k-dpo",
    "breeze-tts2",
    "chatterbox",
    "chatterbox-turbo",
    "coqui",
    "coqui-speakers",
    "cosyvoice",
    "dia",
    "dots-tts",
    "dramabox",
    "echo",
    "elevenlabs-v3",
    "elevenlabs-v4-turbo",
    "f5tts",
    "firered3",
    "fish-15",
    "fish-s2",
    "higgs-v3",
    "hojo-40m-batch",
    "hojo-80m",
    "indextts2",
    "indextts25",
    "inflect-micro",
    "inflect-nano",
    "kittentts",
    "kittentts08",
    "kittentts2",
    "kokoro",
    "lfm2-audio",
    "lfm3-audio",
    "linnet",
    "longcat-1b",
    "longcat-3p5b",
    "luxtts",
    "magpie",
    "maya1",
    "melotts",
    "metavoice",
    "ming-base",
    "ming-current",
    "miotts-01b",
    "miotts-06b",
    "miratts",
    "moss-tts-nano",
    "moss-tts-nano-voices",
    "omnivoice",
    "openvoice",
    "outetts",
    "parler",
    "phonon-31m",
    "piper",
    "pocket-base",
    "pocket55k-final",
    "qwentts-06b",
    "qwentts-17b",
    "ribt",
    "sanotts-amy",
    "sanotts-heart-nano",
    "scyllasband",
    "soprano",
    "sopro",
    "step-editx",
    "styletts2",
    "styletts2-pl",
    "supertonic",
    "supratts",
    "vaniq",
    "vibevoice-15b",
    "vibevoice-realtime",
    "voxcpm",
    "voxtral",
    "wavtts",
    "woof",
    "zipvoice",
    "zonos",
    "zonos3-mini",
)
POOL_SQL = f"model IN ({','.join(repr(m) for m in POOL_MODELS)})"


def contour_spread(profile) -> float | None:
    values = [v for v in profile or [] if v is not None]
    return float(np.std(values)) if len(values) >= CONTOUR_POSITIONS else None


def contour_agreement(profile, contour) -> float | None:
    pairs = [(a, b) for a, b in zip(profile or [], contour or [], strict=False) if None not in (a, b)]
    if len(pairs) < CONTOUR_POSITIONS:
        return None
    take, others = np.array(pairs).T
    if take.std() < 1e-6 or others.std() < 1e-6:
        return 0.0
    return float(np.corrcoef(take, others)[0, 1])


@dataclass
class Consensus:
    contour: list[float | None] | None
    models: int


def consensus_contour(models: list[str], profiles: list[list[float | None] | None]) -> Consensus:
    """The contour the models give one text in one voice: per position the median, over the
    models that have it, of each model's median over its takes."""
    takes: dict[str, list] = {}
    for model, profile in zip(models, profiles, strict=True):
        if profile:
            takes.setdefault(model, []).append(profile)
    if len(takes) < CONSENSUS_MODELS:
        return Consensus(None, len(takes))
    contour = []
    for position in range(max(len(profile) for group in takes.values() for profile in group)):
        medians = [
            statistics.median(values)
            for group in takes.values()
            for values in [[p[position] for p in group if position < len(p) and p[position] is not None]]
            if values
        ]
        contour.append(statistics.median(medians) if len(medians) >= CONSENSUS_MODELS else None)
    return Consensus(contour, len(takes))


# A take is broken, whatever else is right in it, when it speaks in another voice, says other
# words or is unintelligible: below this cosine to its reference, above this WER, below this
# UTMOSv2. A take that failed to generate or did not stop is broken too. The three limits are
# set by hand; of 13,121 generated takes of 57 models they break 513, 433 and 255.
BROKEN_SIMILARITY, BROKEN_WER, BROKEN_MOS = 0.25, 0.3, 1.5


def speaking_rate_bounds():
    return (10.0, 18.0)


def calibrate(voice: str, refs: list[dict], pooled: bool = False) -> Calibration:
    """The limits of a voice, measured on the recording it is cloned from, its first; or,
    `pooled`, of a language, measured on every recording of its voices."""
    measured = refs if pooled else refs[:1]

    def values(key, feature=False):
        return [
            r["features" if feature else "metrics"][key]
            for r in measured
            if r["features" if feature else "metrics"].get(key) is not None
        ]

    def center(key, default=None, feature=False):
        v = values(key, feature)
        return statistics.median(v) if v else default

    def upper(key, minimum, margin, feature=False):
        v = values(key, feature)
        return max(minimum, max(v) + margin) if v else None

    pitch = center("pitch_range", feature=True)
    spreads = [v for r in measured for v in [contour_spread(r["features"].get("intonation_profile"))] if v]
    spread = statistics.median(spreads) if spreads else None
    mos = center("utmosv2")
    vectors = [r["embedding"] for r in refs if r.get("embedding")]
    pair = min((float(np.dot(a, b)) for a, b in itertools.combinations(vectors, 2)), default=None)
    limits = {
        "wrong_speaker": [SPEAKER_FLOOR if pair is not None else None, None],
        "tempo_changes": [None, 1.75],
        "skipped_words": [None, 1.0],
        "hallucinated_vocalizations": [None, upper("insertion_rate", 0.08, 0.05, True)],
        "mispronunciation": [None, 0.0],
        "bad_speed": list(speaking_rate_bounds()),
        "intonation_ignored": [SPREAD_SHARE * spread if spread else None, None],
        "bad_quality": [max(MOS_FLOOR, min(mos - MOS_MARGIN, MOS_CEILING)) if mos else None, None],
        "question_exclamation_ignored": [max(0.5, 0.25 * pitch) if pitch else None, None],
        "inconsistent_generations": [REPEAT_SPEAKER_FLOOR if pair is not None else None, None],
        "not_stopping": [None, 2.0],
        "repeat_rate": [None, 1.25],
        "repeat_local_rate": [None, 1.5],
        "repeat_intonation": [None, REPEAT_INTONATION_LIMIT],
    }
    for kind, floor in [("dot", 0.150), ("comma", 0.075)]:
        limits[kind + "_pause"] = [floor, None]
    baseline = {
        k: center(k) for k in ["wer", "cer", "phonemes_per_second", "utmosv2", "f0_mean_hz", "f0_std_hz"]
    }
    baseline.update(
        reference_similarity=pair,
        pitch_range=pitch,
        wer_limit=0.08,
        spectral_ratio=center("spectral_ratio", feature=True),
        boundary_s=center("boundary_s", 0.0),
        unmarked_gap_s=center("unmarked_gap_s", 0.0),
        comma_pause_s=max(0.075, center("comma_duration_mean_s", 0.075)),
        dot_pause_s=max(0.15, center("dot_duration_mean_s", 0.15)),
    )
    return Calibration(
        voice,
        len(refs),
        [Limit(k, *bounds) for k, bounds in limits.items()],
        Baseline(**baseline),
        "complete"
        if len(refs) >= 2
        and pair is not None
        and all(
            all(r["metrics"].get(k) is not None for k in ["wer", "cer", "utmosv2", "phonemes_per_second"])
            and all(r["features"].get(k) is not None for k in ["pitch_range", "spectral_ratio"])
            for r in measured
        )
        else "incomplete",
        [
            EventLimit(
                label,
                max(
                    0.35,
                    min(
                        0.95,
                        max(e["score"] for r in measured for e in r.get("events", []) if e["label"] == label)
                        + 0.15,
                    ),
                ),
            )
            for label in sorted({e["label"] for r in measured for e in r.get("events", [])})
        ],
    )


def decide(
    text,
    generated,
    metrics,
    features,
    calibration,
    repeat_similarity=None,
    mode="clone",
    baseline="voice",
    consensus=None,
) -> list[Criterion]:
    """`mode`: the take clones a reference voice ("clone") or speaks in a voice of the
    model ("built-in"), which has no reference to be compared with. `baseline`: the
    calibration is the voice's own ("voice") or its language's ("language"). `consensus`:
    the contour the models give the take's text in its voice."""
    f, c = _dict(features), _dict(calibration)
    limits = {item["name"]: [item["lower"], item["upper"]] for item in c["limits"]}
    proxy = "Reference-derived screening threshold; listening review remains authoritative"

    def criterion(name, value, measure, basis=proxy, applicable=True, bounds=None):
        lo, hi = bounds if bounds is not None else limits.get(name, [None, None])
        failed = (
            bool((lo is not None and value < lo) or (hi is not None and value > hi))
            if applicable and value is not None and (lo is not None or hi is not None)
            else None
        )
        return Criterion(
            name, value, lo, hi, failed, measure, basis, "applicable" if applicable else "not_applicable"
        )

    rate, phones = c["baseline"].get("phonemes_per_second"), metrics.get("phoneme_count")
    positions = list(re.finditer(r"[^\W_]+", text, re.UNICODE))
    needed = {"dot": 0, "comma": 0}
    for i in range(len(positions) - 1):
        between = text[positions[i].end() : positions[i + 1].start()]
        if "." in between:
            needed["dot"] += 1
        elif "," in between:
            needed["comma"] += 1
    expected = phones / rate if rate and phones else None
    if expected is not None:
        expected += c["baseline"].get("boundary_s", 0.0)
        expected += max(0, len(positions) - 1 - sum(needed.values())) * c["baseline"].get(
            "unmarked_gap_s", 0.0
        )
        expected += needed["comma"] * c["baseline"].get("comma_pause_s", 0.075)
        expected += needed["dot"] * c["baseline"].get("dot_pause_s", 0.15)
    duration = generated.get("duration_s")
    ratio = duration / expected if expected and duration else None
    stop = criterion(
        "not_stopping", ratio, "Duration / expected speech, boundary silence and punctuation pauses"
    )
    stop.basis = f"Expected duration {expected}; reference boundary {c['baseline'].get('boundary_s', 0.0)} s; reference punctuation and word-gap pauses"
    if stop.failed is True:
        stop.failed = None
        stop.basis += "; duration above twice expected is a warning, not proof of looping"
        if f.get("word_count", 0) > max(1.5 * f.get("reference_words", 0), f.get("reference_words", 0) + 3):
            stop.failed = True
            stop.basis += "; excess generated words confirm continued output"
    if (
        metrics.get("wer") is not None
        and metrics["wer"] >= 1
        and f.get("repeated_fraction") is not None
        and f["repeated_fraction"] > 0.35
        and f["word_count"] > 1.5 * f["reference_words"]
    ):
        stop.failed, stop.basis = True, "WER >= 1; repeated trigrams > 35%; output words > 1.5 times target"
    if generated.get("status") != "ok":
        message = (generated.get("error") or "").lower()
        stop.failed = (
            True if any(v in message for v in ["timeout", "exceeded", "generationlimiterror"]) else None
        )
    looping = stop.failed is True
    wer, cer = metrics.get("wer"), metrics.get("cer")
    transcript_values = [
        value / threshold for value, threshold in ((wer, 0.08), (cer, 0.04)) if value is not None
    ]
    transcript_ratio = (
        max(transcript_values)
        if transcript_values and (len(transcript_values) == 2 or max(transcript_values) > 1)
        else None
    )
    from .pronunciation import NOT_EVALUATED, pronunciation_findings

    pronunciation = metrics.get("pronunciation")
    pronunciation_calibration = metrics.get("pronunciation_calibration")
    findings, scored, unresolved = pronunciation_findings(pronunciation, pronunciation_calibration)
    overlapping = [w for w in findings if w["transcript_error"]]
    transcript_failed = transcript_ratio is not None and transcript_ratio > 1 and not looping
    independent = [w for w in findings if not (transcript_failed and w["transcript_error"])]
    duplicate_only = bool(findings) and not independent and transcript_failed
    words = [_dict(w) for w in (pronunciation or {}).get("words") or []]
    evaluated = not words or any(w["reason"] != NOT_EVALUATED for w in words)
    # The verdict covers the scored words; it needs more of them than words left unresolved.
    pronunciation_value = len(independent) if independent or scored > unresolved else None

    event_limits = {e["label"]: e["upper"] for e in c.get("event_limits") or []}
    audio_events = [_dict(e) for e in metrics.get("audio_events") or []]
    strongest = (
        max(audio_events, key=lambda e: e["score"] / event_limits.get(e["label"], 0.35))
        if audio_events
        else None
    )
    vocal = strongest["score"] / event_limits.get(strongest["label"], 0.35) if strongest else None
    vocal_basis = (
        f"AST {strongest['label']}: confidence {strongest['score']:.3f}, reference-derived threshold {event_limits.get(strongest['label'], 0.35):.3f}"
        if strongest
        else "Audio-event measurement unavailable"
    )

    consistency = (
        _dict(repeat_similarity)
        if isinstance(repeat_similarity, (dict, RepeatScore))
        else {"minimum_similarity": repeat_similarity}
    )
    deviations = []
    similarity = consistency.get("minimum_similarity")
    lower = limits["inconsistent_generations"][0]
    if similarity is not None and lower is not None:
        deviations.append((1 - similarity) / max(1 - lower, 1e-6))
    for name, limit in [
        ("rate_ratio", "repeat_rate"),
        ("intonation_rms", "repeat_intonation"),
        ("local_rate_ratio", "repeat_local_rate"),
    ]:
        if consistency.get(name) is not None:
            deviations.append(consistency[name] / limits[limit][1])
    repeat_value = max(deviations) if deviations else None
    repeat_check = criterion(
        "inconsistent_generations",
        repeat_value,
        "Maximum identity, rate and aligned-intonation deviation",
        f"Pair cosine {similarity}; rate ratio {consistency.get('rate_ratio')}; local rate ratio {consistency.get('local_rate_ratio')}; intonation RMS {consistency.get('intonation_rms')}",
        bounds=[None, 1.0],
    )
    if repeat_check.failed is False and any(
        consistency.get(k) is None for k in ["minimum_similarity", "rate_ratio", "intonation_rms"]
    ):
        repeat_check.failed = None
        repeat_check.basis += "; insufficient aligned evidence"

    profile = f.get("intonation_profile")
    spread, spread_floor = contour_spread(profile), limits.get("intonation_ignored", [None])[0]
    agreement = contour_agreement(profile, _dict(consensus)["contour"] if consensus else None)
    margins = ([spread / spread_floor] if spread is not None and spread_floor else []) + (
        [agreement / AGREEMENT_FLOOR] if agreement is not None else []
    )
    intonation = criterion(
        "intonation_ignored",
        min(margins) if margins else None,
        "Word contour: spread / required spread, agreement with the models' contour / required",
        f"Spread {spread} semitones, required {spread_floor}; correlation {agreement} with the contour "
        f"the models give this text in this voice, required {AGREEMENT_FLOOR}",
        applicable=2 * len(positions) >= CONTOUR_POSITIONS,
        bounds=[1.0, None],
    )

    result = [
        criterion(
            "wrong_speaker",
            metrics.get("voice_similarity"),
            "WeSpeaker cosine",
            f"Cosine to the reference below {SPEAKER_FLOOR}",
            applicable=mode == "clone",
        ),
        criterion(
            "tempo_changes",
            f.get("tempo_ratio"),
            "Parakeet-aligned local speech-rate p90/p10",
            applicable=f.get("reference_words", 0) >= 8,
        ),
        criterion(
            "skipped_words",
            transcript_ratio,
            "Maximum WER / 0.08 and CER / 0.04",
            f"WER {wer}; CER {cer}; thresholds 0.08 / 0.04; looping excluded",
            applicable=not looping,
            bounds=[None, 1.0],
        ),
        intonation,
        criterion(
            "hallucinated_vocalizations",
            vocal,
            "AST vocal-event confidence / reference threshold",
            vocal_basis,
            bounds=[None, 1.0],
        ),
        repeat_check,
        criterion(
            "bad_speed", metrics.get("phonemes_per_second"), "Phonemes / Parakeet-aligned non-silent second"
        ),
        criterion(
            "mispronunciation",
            pronunciation_value,
            "Independent acoustically flagged words",
            f"{len(findings)} acoustic candidates; {len(overlapping)} share transcript errors; {scored} words scored; {unresolved} unresolved. Overlapping findings counted under WER/CER when that check fails.",
            applicable=not looping and not duplicate_only and evaluated,
            bounds=[None, 0.0],
        ),
        criterion(
            "bad_quality",
            metrics.get("utmosv2"),
            "UTMOSv2",
            f"Below {MOS_FLOOR}, or below {MOS_CEILING} and {MOS_MARGIN} under the reference",
        ),
    ]
    pauses = [_dict(e) for e in metrics.get("punctuation_events") or []]
    margins = [e["duration_s"] / limits[e["kind"] + "_pause"][0] for e in pauses if needed.get(e["kind"], 0)]
    pause_check = criterion(
        "punctuation_ignored",
        min(margins) if margins else None,
        "Minimum aligned pause / required pause",
        "Every aligned comma >= 75 ms and period >= 150 ms",
        applicable=bool(sum(needed.values())),
        bounds=[1.0, None],
    )
    if pause_check.failed is False and len(margins) < sum(needed.values()):
        pause_check.failed = None
        pause_check.basis += "; some punctuation boundaries are unaligned"
    result.append(pause_check)

    pitch_limit = max(0.75, 0.5 * (c["baseline"].get("pitch_range") or 0))
    endings = [_dict(v) for v in f.get("marked_endings") or []]
    prominence = []
    missing = False
    for ending in endings:
        pitch = ending.get("pitch_range")
        energy = ending.get("energy_delta")
        if ending["kind"] == "question":
            value = pitch / pitch_limit if pitch is not None else None
        elif ending["kind"] == "exclamation":
            cues = ([pitch / pitch_limit] if pitch is not None else []) + (
                [max(0.0, energy) / 2.0] if energy is not None else []
            )
            value = max(cues) if cues else None
            if value is not None and value < 1.0 and (pitch is None or energy is None):
                value = None
        else:
            value = None
        if value is None:
            missing = True
        else:
            prominence.append(value)
    marked = criterion(
        "question_exclamation_ignored",
        min(prominence) if prominence else None,
        "Aligned question-pitch / exclamation pitch-or-energy prominence",
        f"Question pitch range >= {pitch_limit:.3f} semitones; exclamation pitch or >= 2 dB local emphasis; does not classify semantic appropriateness",
        applicable=any(mark in text for mark in "?!"),
        bounds=[1.0, None],
    )
    if marked.failed is False and missing:
        marked.failed = None
    result.append(marked)
    if generated.get("status") != "ok":
        for item in result:
            item.failed = None
    result.append(stop)
    if generated.get("status") == "ok":
        # A check that applies to the text has a verdict: it fails on evidence of its problem
        # and passes without it. One that does not apply has none and is counted nowhere.
        for item in result:
            if item.applicability == "not_applicable":
                item.failed = None
                item.basis += (
                    "; does not apply to a built-in voice"
                    if item.name == "wrong_speaker" and mode != "clone"
                    else "; does not apply to this text"
                )
            elif item.failed is None:
                item.failed = False
                item.basis += "; no measured evidence of this problem"
    if baseline == "language":
        for item in result:
            if item.applicability == "applicable":
                item.basis += "; judged against the language baseline: the voice has no reference recordings"
    return sorted(result, key=lambda item: list(LABELS).index(item.name))


def rank_voices(samples):
    ranked = []
    for voice in sorted({r["speaker"] for r in samples}):
        rows = [r for r in samples if r["speaker"] == voice]
        checks = []
        seen_entries = set()
        for row in rows:
            entry = row.get("case_id", row.get("id"))
            for name, check in row.get("criteria", {}).items():
                if check["applicability"] != "applicable":
                    continue
                if name == "inconsistent_generations" and entry in seen_entries:
                    continue
                checks.append(check)
            seen_entries.add(entry)
        passed = sum(c["failed"] is False for c in checks)
        failed = sum(c["failed"] is True for c in checks)
        pending = sum(c["failed"] is None for c in checks) if checks else len(rows) * len(LABELS)
        hard = sum(c["failed"] is True and c["name"] in HARD_GATES for c in checks)
        ranked.append(
            dict(
                voice=voice,
                language=rows[0]["language"],
                samples=len(rows),
                passed=passed,
                failed=failed,
                pending=pending,
                pass_fraction=passed / max(1, len(checks)),
                hard_failures=hard,
                status="disqualified" if hard else "pending" if pending else "pass",
                metrics={
                    k: statistics.mean(v)
                    if (
                        v := [
                            r["metrics"][k]
                            for r in rows
                            if r["metrics"].get(k) is not None
                            and not (
                                k in {"wer", "cer"}
                                and r.get("criteria", {}).get("not_stopping", {}).get("failed") is True
                            )
                        ]
                    )
                    else None
                    for k in ["wer", "cer", "utmosv2", "voice_similarity", "phonemes_per_second"]
                },
            )
        )
    ranked.sort(
        key=lambda r: (
            r["hard_failures"] > 0,
            -r["pass_fraction"],
            r["hard_failures"],
            r["failed"],
            r["voice"],
        )
    )
    for i, r in enumerate(ranked, 1):
        r["rank"] = i
    return ranked


class CalibrationNode:
    pooled = False

    def __call__(
        self,
        voice: str,
        acoustic: list[ScoreRow],
        asr: list[ScoreRow],
        identity: list[ScoreRow],
        utmos: list[ScoreRow],
        generated: list[GeneratedAudio],
        features: list[Features],
        events: list[ScoreRow],
        artifacts: list[ScoreRow],
    ) -> Calibration:
        references = []
        for ac, transcript, speaker, quality, signal, feature, event, artifact in zip(
            acoustic, asr, identity, utmos, generated, features, events, artifacts, strict=True
        ):
            metrics = {
                k: v
                for group in [ac, transcript, quality, signal, event, artifact]
                for k, v in _dict(group).items()
                if v is not None
            }
            metrics["phonemes_per_second"] = _dict(transcript).get("phonemes_per_second")
            aligned_words = [_dict(w) for w in (_dict(transcript).get("words") or [])]
            if aligned_words:
                metrics["boundary_s"] = max(0.0, aligned_words[0]["start"]) + max(
                    0.0, _dict(signal)["duration_s"] - aligned_words[-1]["end"]
                )
                gaps = [
                    max(0.0, b["start"] - a["end"])
                    for a, b in zip(aligned_words, aligned_words[1:], strict=False)
                ]
                pauses = [_dict(v) for v in (_dict(transcript).get("punctuation_events") or [])]
                metrics["unmarked_gap_s"] = max(0.0, sum(gaps) - sum(v["duration_s"] for v in pauses)) / max(
                    1, len(gaps) - len(pauses)
                )
            references.append(
                dict(
                    metrics=metrics,
                    events=[_dict(e) for e in (_dict(event).get("audio_events") or [])],
                    features=_dict(feature),
                    embedding=_dict(speaker)["embedding"],
                    windows=[_dict(w) for w in (_dict(speaker).get("windows") or [])],
                )
            )
        return calibrate(voice, references, self.pooled)


class LanguageCalibration(CalibrationNode):
    """The baseline of a language, for a voice without reference recordings: `voice` is
    the language, and the lists hold every reference recording of its voices."""

    pooled = True


@dataclass
class RepeatScore:
    minimum_similarity: float | None
    generations: int
    expected: int
    rate_ratio: float | None = None
    intonation_rms: float | None = None
    local_rate_ratio: float | None = None


def repeat_similarity(
    embeddings: list[list[float] | None], rates=None, profiles=None, durations=None
) -> RepeatScore:
    valid = [v for v in embeddings if v]
    similarity = (
        min((float(np.dot(a, b)) for a, b in itertools.combinations(valid, 2)), default=None)
        if len(valid) == len(embeddings)
        else None
    )
    result = RepeatScore(similarity, len(valid), len(embeddings))
    if rates and all(v is not None and v > 0 for v in rates):
        result.rate_ratio = max(rates) / min(rates)
    pitch_errors, local_errors = [], []
    for a, b in itertools.combinations(profiles or [], 2):
        pairs = [(x, y) for x, y in zip(a or [], b or [], strict=False) if x is not None and y is not None]
        if len(pairs) >= 2:
            left, right = np.array(pairs).T
            left, right = left - np.median(left), right - np.median(right)
            pitch_errors.append(float(np.sqrt(np.mean((left - right) ** 2))))
    for a, b in itertools.combinations(durations or [], 2):
        for start in range(0, min(len(a or []), len(b or [])), 4):
            x, y = a[start : start + 4], b[start : start + 4]
            if len(x) == 4 and all(v is not None for v in x + y) and min(sum(x), sum(y)) >= 0.3:
                local_errors.append(max(sum(x), sum(y)) / min(sum(x), sum(y)))
    result.intonation_rms = max(pitch_errors) if pitch_errors else None
    result.local_rate_ratio = float(np.percentile(local_errors, 90)) if local_errors else None
    return result


@dataclass
class VoiceMetrics:
    wer: float | None
    cer: float | None
    utmosv2: float | None
    voice_similarity: float | None
    phonemes_per_second: float | None


@dataclass
class VoiceAggregate:
    voice: str
    language: str
    samples: int
    passed: int
    failed: int
    pending: int
    pass_fraction: float
    hard_failures: int
    status: str
    metrics: VoiceMetrics


class AggregateVoice:
    def __call__(
        self,
        voice: str,
        language: str,
        samples: int,
        passed: int,
        failed: int,
        pending: int,
        hard: int,
        wer: float | None,
        cer: float | None,
        utmos: float | None,
        similarity: float | None,
        rate: float | None,
    ) -> VoiceAggregate:
        applicable = passed + failed + pending
        return VoiceAggregate(
            voice,
            language,
            samples,
            passed,
            failed,
            pending,
            passed / max(1, applicable),
            hard,
            "disqualified" if hard else "pending" if pending or not applicable else "pass",
            VoiceMetrics(wer, cer, utmos, similarity, rate),
        )


class DecisionNode:
    def __call__(
        self,
        text: str,
        generated,
        features,
        acoustic,
        asr,
        voice,
        utmos,
        calibration: Calibration,
        repeat_similarity: RepeatScore,
        events: ScoreRow,
        artifacts: ScoreRow,
        pronunciation: PronunciationScore,
        pronunciation_calibration: PronunciationCalibration,
        mode: str,
        language_calibration: Calibration,
        consensus: Consensus,
    ) -> list[Criterion]:
        baseline = "voice" if calibration is not None else "language"
        calibration = calibration if calibration is not None else language_calibration
        if any(
            value is None
            for value in [
                generated,
                features,
                acoustic,
                asr,
                voice,
                utmos,
                calibration,
                repeat_similarity,
                events,
                artifacts,
                pronunciation,
                pronunciation_calibration,
                consensus,
            ]
        ):
            return [
                Criterion(
                    name,
                    None,
                    None,
                    None,
                    None,
                    "Awaiting measurements",
                    "Reference calibration and measurements pending",
                )
                for name in LABELS
            ]
        metrics = {}
        for group in [acoustic, asr, voice, utmos, generated, events, artifacts]:
            metrics.update({k: v for k, v in _dict(group).items() if v is not None})
        metrics["phonemes_per_second"] = _dict(asr).get("phonemes_per_second")
        metrics["pronunciation"] = _dict(pronunciation)
        metrics["pronunciation_calibration"] = _dict(pronunciation_calibration)
        return decide(
            text,
            _dict(generated),
            metrics,
            features,
            _dict(calibration),
            repeat_similarity,
            mode,
            baseline,
            consensus,
        )


class BatchFeatures(FeatureNode):
    def __call__(
        self, text: list[str], generated: list[GeneratedAudio], acoustic: list[ScoreRow], asr: list[ScoreRow]
    ) -> list[Features]:
        return [
            super(BatchFeatures, self).__call__(*row)
            for row in zip(text, generated, acoustic, asr, strict=True)
        ]


class BatchDecisions(DecisionNode):
    def __call__(
        self,
        text: list[str],
        generated: list[GeneratedAudio],
        features: list[Features],
        acoustic: list[ScoreRow],
        asr: list[ScoreRow],
        voice: list[ScoreRow],
        utmos: list[ScoreRow],
        calibration: list[Calibration],
        repeat_similarity: list[RepeatScore],
        events: list[ScoreRow],
        artifacts: list[ScoreRow],
        pronunciation: list[PronunciationScore],
        pronunciation_calibration: list[PronunciationCalibration],
        mode: list[str],
        language_calibration: list[Calibration],
        consensus: list[Consensus],
    ) -> list[list[Criterion]]:
        return [
            super(BatchDecisions, self).__call__(*row)
            for row in zip(
                text,
                generated,
                features,
                acoustic,
                asr,
                voice,
                utmos,
                calibration,
                repeat_similarity,
                events,
                artifacts,
                pronunciation,
                pronunciation_calibration,
                mode,
                language_calibration,
                consensus,
                strict=True,
            )
        ]


def batch_repeat_similarity(
    embeddings: list[list[list[float] | None]],
    rates: list[list[float | None]],
    profiles: list[list[list[float | None] | None]],
    durations: list[list[list[float | None] | None]],
) -> list[RepeatScore]:
    return [repeat_similarity(*values) for values in zip(embeddings, rates, profiles, durations, strict=True)]


def batch_consensus_contour(
    models: list[list[str]], profiles: list[list[list[float | None] | None]]
) -> list[Consensus]:
    return [consensus_contour(*values) for values in zip(models, profiles, strict=True)]


def own_reference_similarity(
    embedding: list[list[float] | None], reference: list[list[float] | None]
) -> list[float | None]:
    """The cosine of each take's speaker embedding to that of the take its voice has as
    reference; none where either take has no embedding."""
    return [
        float(np.clip(np.dot(a, b) / (np.linalg.norm(a) * np.linalg.norm(b)), -1.0, 1.0)) if a and b else None
        for a, b in zip(embedding, reference, strict=True)
    ]
