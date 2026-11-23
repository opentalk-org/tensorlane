"""Word detectors: extra, missing, repeated and filler words, no speech, mispronunciation and accent.

Every word value starts from one alignment of the transcript with the text (`align`): each heard
word is matched, substituted (it stands for a text word: a mispronunciation, or a word split in two)
or inserted, and each text word is heard, substituted or missing. Letters are then aligned between
two matched words only, so a word the ASR splits ("na liczanie" for "naliczanie") or cuts ("six" for
"sixty") is neither extra nor missing. Times come from the transcript's timestamps and the VAD.
"""

import difflib
import math

import numpy as np

from .alignment import tokens
from .metrics import edit_distance

RATE = 16000
FILLERS = {
    "uh",
    "um",
    "uhm",
    "umm",
    "eh",
    "ehm",
    "er",
    "erm",
    "ah",
    "hmm",
    "hm",
    "mhm",
    "yyy",
    "yy",
    "eee",
    "ee",
    "eem",
}
NUMBERS = {
    "zero", "one", "two", "three", "four", "five", "six", "seven", "eight", "nine", "ten", "eleven", "twelve",
    "thirteen", "fourteen", "fifteen", "sixteen", "seventeen", "eighteen", "nineteen", "twenty", "thirty",
    "forty", "fifty", "sixty", "seventy", "eighty", "ninety", "hundred", "thousand", "million",
}  # fmt: skip
EDGE_S = 0.25  # VAD speech this close to a heard word belongs to it (80 ms timestamps that end early)
ASR_FAILED_S = 1.0  # an empty transcript of this much speech is the ASR's failure, not the take's
QUIET_DB = -10.0  # unheard speech counts when its loudest 30 ms is at most this far below the take's speech
ATTACHED_S = 0.3  # unheard speech that continues a heard word's run counts from this long
VOICED = 0.3  # unheard speech counts when this share of its 60 ms frames is voiced
ASR_STEP_S = 0.08  # a heard word this short is often the tail of its neighbour ("thanks said")
SPLIT = 0.8  # heard words between two matches, joined, this similar to the text there are that text split in pieces
REPLACED = 0.4  # a heard word standing for a text word with less letter similarity is another word
LOW_SCORE_WEIGHT = 0.05  # a take whose recognised words all score below -2 counts 5 % more words as others
NO_SPEECH_S = 0.15  # less audible speech than this is no speech
AUDIBLE_DB = -45.0  # a voiced 30 ms frame this loud (RMS, dBFS) is speech a listener hears, VAD or not
AUDIBLE_BELOW_S = 1.0  # takes with less VAD speech than this are also searched for voiced frames
IN_SPEECH = 0.5  # a scored word in VAD speech for this share of its span is scored on speech
SILENT_DB = -20.0  # a 30 ms frame this far below the take's median speech frame is silence
SOUND_SHARE = (
    0.3  # any other scored word with less than this share of its frames above silence was scored on silence
)


def _get(value, key):
    return None if value is None else (value if isinstance(value, dict) else vars(value)).get(key)


def speech_runs(vad):
    """(start, end) seconds of each run of VAD speech."""
    if _get(vad, "status") != "ok":
        return []
    voiced, hop = np.asarray(_get(vad, "speech")) > 0.5, _get(vad, "hop_s")
    edges = np.flatnonzero(np.diff(np.concatenate([[0], voiced.astype(np.int8), [0]])))
    return [(a * hop, b * hop) for a, b in zip(edges[::2], edges[1::2], strict=True)]


def _similar(a, b):
    return difflib.SequenceMatcher(None, a, b, autojunk=False).ratio()


def split_shared(words):
    """The transcript's words with the time of each ASR token shared evenly by the words written out of it:
    "2026" heard as "twenty twenty six" gives each a third of the token, not all of it."""
    out, i = [], 0
    while i < len(words):
        j = i
        while j + 1 < len(words) and (words[j + 1]["start"], words[j + 1]["end"]) == (
            words[i]["start"],
            words[i]["end"],
        ):
            j += 1
        if j == i:
            out.append(words[i])
        else:
            a, step = words[i]["start"], (words[i]["end"] - words[i]["start"]) / (j - i + 1)
            out += [
                dict(words[k], start=a + (k - i) * step, end=a + (k - i + 1) * step) for k in range(i, j + 1)
            ]
        i = j + 1
    return out


def _bigrams(word):
    word = f" {word} "
    return {word[i : i + 2] for i in range(len(word) - 1)}


def _dice(a, b):
    x, y = _bigrams(a), _bigrams(b)
    return 2 * len(x & y) / (len(x) + len(y))


def _substitution_costs(expected, heard):
    """1 - the Dice similarity of every text word's letter bigrams with every heard word's, as a matrix."""
    words = sorted(set(expected) | set(heard))
    grams = [_bigrams(w) for w in words]
    vocabulary = {g: k for k, g in enumerate({g for gs in grams for g in gs})}
    incidence = np.zeros((len(words), len(vocabulary)), dtype=np.float32)
    for row, gs in zip(incidence, grams, strict=True):
        row[[vocabulary[g] for g in gs]] = 1.0
    index = {w: k for k, w in enumerate(words)}
    a = incidence[[index[w] for w in expected]]
    b = incidence[[index[w] for w in heard]]
    sizes = a.sum(1)[:, None] + b.sum(1)[None, :]
    return 1.0 - 2.0 * (a @ b.T).astype(np.float64) / sizes


def word_alignment(expected, heard):
    """A minimum-edit alignment of two word lists, a substitution costing 1 - the Dice similarity of the
    letter bigrams of its words, edges included (so "tysięcz" stands for "tysięcy", not for the next word,
    and "iz" for "is"): per heard word, the index of the text word it matches or stands for (None:
    inserted); per text word, whether a heard word stands for it. Of equal alignments it keeps the one
    that matches a text word to the earliest heard copy of it: a text said again ends inserted, and the
    repeat is the second copy, where a listener hears it."""
    n, m = len(expected), len(heard)
    sub = _substitution_costs(expected, heard) if n and m else np.zeros((n, m))
    cost = np.zeros((n + 1, m + 1))
    cost[:, 0], cost[0, :] = np.arange(n + 1), np.arange(m + 1)
    steps = np.arange(m + 1, dtype=np.float64)
    for i in range(1, n + 1):
        base = np.empty(m + 1)
        base[0] = cost[i - 1, 0] + 1
        base[1:] = np.minimum(cost[i - 1, :-1] + sub[i - 1], cost[i - 1, 1:] + 1)
        cost[i] = np.minimum.accumulate(base - steps) + steps
    to_text, i, j = [None] * m, n, m
    while i and j:
        diagonal = abs(cost[i, j] - cost[i - 1, j - 1] - sub[i - 1, j - 1]) < 1e-9
        if abs(cost[i, j] - cost[i, j - 1] - 1) < 1e-9 and (not diagonal or expected[i - 1] == heard[j - 1]):
            j -= 1
        elif diagonal:
            to_text[j - 1] = i - 1
            i, j = i - 1, j - 1
        else:
            i -= 1
    said = [False] * n
    for t in to_text:
        if t is not None:
            said[t] = True
    return to_text, said


def _letter_shares(expected, heard):
    """The share of each text word's letters and of each heard word's letters that a character
    alignment of the two pairs with a letter of the other side."""
    ref, hyp = " ".join(expected), " ".join(heard)
    ref_owner = [i for i, w in enumerate(expected) for _ in range(len(w) + 1)]
    hyp_owner = [j for j, w in enumerate(heard) for _ in range(len(w) + 1)]
    ref_used, hyp_used = np.zeros(len(expected)), np.zeros(len(heard))
    for op, i1, i2, j1, j2 in difflib.SequenceMatcher(None, ref, hyp, autojunk=False).get_opcodes():
        if op in ("equal", "replace"):
            for j in range(j1, j2):
                if hyp[j] != " ":
                    hyp_used[hyp_owner[j]] += min(1.0, (i2 - i1) / (j2 - j1))
            for i in range(i1, i2):
                if ref[i] != " ":
                    ref_used[ref_owner[i]] += min(1.0, (j2 - j1) / (i2 - i1))
    return (
        np.minimum(1.0, ref_used / np.maximum(1, [len(w) for w in expected])),
        np.minimum(1.0, hyp_used / np.maximum(1, [len(w) for w in heard])),
    )


def align(text, words):
    """The transcript's `words` with `kind` (match, sub: it stands for a text word, insert),
    `expected` (that text word) and `extra` (the share of its letters no text letter accounts for, or
    1.0 when it sits between two matches with more heard words than text words that are not one text
    split in pieces: "prussian in segan said" for "proszę czekać" holds two whole extra words, "na
    liczanie" for "naliczanie" none); and the text's words with `at` (the heard word standing for it) and `missing`: no heard word stands
    for it and fewer than half its letters were heard."""
    expected = tokens(text)
    heard = [w["word"] for w in words]
    to_text, said = word_alignment(expected, heard)
    ref_share, hyp_share = np.zeros(len(expected)), np.zeros(len(heard))
    anchors = [(-1, -1)] + [
        (t, j) for j, t in enumerate(to_text) if t is not None and expected[t] == heard[j]
    ]
    anchors.append((len(expected), len(heard)))
    for (t0, j0), (t1, j1) in zip(anchors, anchors[1:], strict=False):
        said_here, heard_here = expected[t0 + 1 : t1], heard[j0 + 1 : j1]
        if (
            heard_here
            and len(heard_here) > len(said_here)
            and _similar("".join(heard_here), "".join(said_here)) < SPLIT
        ):
            hyp_share[j0 + 1 : j1] = 0.0
            ref_share[t0 + 1 : t1] = _letter_shares(said_here, heard_here)[0] if said_here else 0.0
        elif said_here or heard_here:
            ref_share[t0 + 1 : t1], hyp_share[j0 + 1 : j1] = _letter_shares(said_here, heard_here)
        if 0 <= t0 and 0 <= j0:
            ref_share[t0] = hyp_share[j0] = 1.0
    out = []
    for j, w in enumerate(words):
        t = to_text[j]
        kind = "insert" if t is None else "match" if expected[t] == heard[j] else "sub"
        out.append(
            dict(
                word=w["word"],
                start=w["start"],
                end=w["end"],
                kind=kind,
                expected=None if t is None else expected[t],
                extra=1.0 - hyp_share[j],
            )
        )
    at = [None] * len(expected)
    for j, t in enumerate(to_text):
        if t is not None:
            at[t] = j
    text_words = [
        dict(word=w, at=at[i], missing=not said[i] and ref_share[i] < 0.5) for i, w in enumerate(expected)
    ]
    return out, text_words


def _same(a, b):
    return a == b or (min(len(a), len(b)) >= 4 and _similar(a, b) >= 0.8)


def repeats(words, longest=20):
    """Indices of inserted words that say again what was just said ("your your", a sentence twice in
    a row: a k-gram followed by itself), or that repeat two or more heard words from elsewhere."""
    heard = [w["word"] for w in words]
    inserted = [w["kind"] == "insert" for w in words]
    out = set()
    if not any(inserted):
        return out
    for k in range(1, min(longest, len(heard) // 2) + 1):
        for a in range(len(heard) - 2 * k + 1):
            span = range(a, a + 2 * k)
            if any(inserted[i] for i in span) and all(
                _same(heard[a + i], heard[a + k + i]) for i in range(k)
            ):
                out.update(i for i in span if inserted[i])
    for k in range(2, min(longest, len(heard)) + 1):
        seen = {}
        for a in range(len(heard) - k + 1):
            seen.setdefault(tuple(heard[a : a + k]), []).append(a)
        for starts in seen.values():
            if len(starts) > 1:
                out.update(i for a in starts for i in range(a, a + k) if inserted[i])
    return out


def _kind(words, i, repeated):
    """What a heard word is to a listener: None (a text word), a filler, a repeat, an extra word, a
    replaced word (it stands for a text word but shares little with it), a mispronounced word."""
    w = words[i]
    if w["kind"] == "match":
        return None
    if w["word"] in FILLERS:
        return "filler"
    if i in repeated:
        return "repeat"
    if w["kind"] == "sub":
        return "replaced" if _similar(w["word"], w["expected"]) < REPLACED else "mispronounced"
    if (
        w["word"] == "and"
        and 0 < i < len(words) - 1
        and {words[i - 1]["word"], words[i + 1]["word"]} <= NUMBERS
    ):
        return None
    return "extra" if w["extra"] > 0 else None


def _uncovered(runs, spans):
    """The parts of the speech `runs` outside every span."""
    out = []
    for a, b in runs:
        pieces = [(a, b)]
        for c, d in spans:
            pieces = [p for x, y in pieces for p in ((x, min(y, c)), (max(x, d), y)) if p[1] - p[0] > 1e-6]
        out += pieces
    return out


def _relative_levels(samples, pieces, vad):
    """Each piece's 30 ms frame levels, in dB against the median 30 ms of the take's VAD speech."""
    hop = int(0.03 * RATE)
    frames = len(samples) // hop
    if not frames:
        return [np.zeros(0)] * len(pieces)
    level = 10 * np.log10(
        np.mean(samples[: frames * hop].reshape(frames, hop).astype(np.float64) ** 2, 1) + 1e-10
    )
    voiced = np.asarray(_get(vad, "speech")) > 0.5
    steps = np.minimum((np.arange(frames) * 0.03 / _get(vad, "hop_s")).astype(int), len(voiced) - 1)
    reference = np.median(level[voiced[steps]]) if voiced[steps].any() else np.median(level)
    return [
        level[max(0, int(a / 0.03)) : max(int(a / 0.03) + 1, int(b / 0.03))] - reference for a, b in pieces
    ]


def _levels(samples, pieces, vad):
    """Each piece's loudest 30 ms, in dB against the median 30 ms of the take's VAD speech."""
    return [float(part.max()) if len(part) else None for part in _relative_levels(samples, pieces, vad)]


def voiced_share(samples, a, b):
    """The share of 60 ms frames (30 ms apart) from a to b seconds whose normalized autocorrelation
    peaks above 0.5 at a pitch of 60-400 Hz: a word is voiced, a breath or a trailing "s" is not."""
    seg = samples[int(a * RATE) : int(b * RATE)].astype(np.float64)
    width, hop = int(0.06 * RATE), int(0.03 * RATE)
    if len(seg) < width:
        return 0.0
    frames = np.lib.stride_tricks.sliding_window_view(seg, width)[::hop]
    frames = frames - frames.mean(1, keepdims=True)
    r = np.fft.irfft(np.abs(np.fft.rfft(frames, 2 * width, axis=1)) ** 2, axis=1)[:, :width]
    r = r / np.maximum(r[:, :1], 1e-12)
    return float(np.mean(r[:, RATE // 400 : RATE // 60].max(1) > 0.5))


def events(text, words, vad, samples):
    """Every word event of a take as dict(kind, start, end, weight, note): the heard words that are
    not the text's (extra, replaced, repeat, filler, mispronounced), the missing text words (placed
    between their heard neighbours), and the voiced speech the ASR did not hear (`unheard_edge`
    before the first or after the last heard word, `unheard_gap` between words): a separate run of
    VAD speech, or ATTACHED_S of a heard word's run beyond it, at most QUIET_DB below the take's
    speech. A text word missing before the first heard word is placed from the first speech, after the
    last one up to the last speech. `partial` (not counted) is a heard word that is part of its text word
    ("six" for "sixty"). None when the ASR heard nothing in ASR_FAILED_S of speech: then it failed, not
    the take."""
    words = split_shared(words)
    found, text_words = align(text, words)
    speech = speech_runs(vad)
    if not words and sum(b - a for a, b in speech) >= ASR_FAILED_S:
        return None
    repeated = repeats(found)
    out = []
    for i, w in enumerate(found):
        kind = _kind(found, i, repeated)
        if kind:
            out.append(
                dict(
                    kind=kind,
                    start=w["start"],
                    end=w["end"],
                    weight=w["extra"] if kind == "extra" else 1.0,
                    note=w["word"] + (f" for {w['expected']}" if w["expected"] else ""),
                )
            )
        if w["kind"] == "sub" and len(w["word"]) >= 3 and w["word"] in w["expected"]:
            out.append(
                dict(
                    kind="partial",
                    start=w["start"],
                    end=w["end"],
                    weight=0.0,
                    note=f"{w['expected']} heard as {w['word']}",
                )
            )
    first_speech = speech[0][0] if speech else 0.0
    last_speech = speech[-1][1] if speech else 0.0
    for t, tw in enumerate(text_words):
        if tw["missing"]:
            before = [x["at"] for x in text_words[:t] if x["at"] is not None]
            after = [x["at"] for x in text_words[t + 1 :] if x["at"] is not None]
            end = found[after[0]]["start"] if after else max(last_speech, found[-1]["end"] if found else 0.0)
            start = found[before[-1]]["end"] if before else min(first_speech, end)
            out.append(dict(kind="missing", start=start, end=max(start, end), weight=1.0, note=tw["word"]))
    spans = [(w["start"] - EDGE_S, w["end"] + EDGE_S) for w in words]
    pieces = [(a, b) for a, b in _uncovered(speech, spans) if (a, b) in speech or b - a >= ATTACHED_S]
    pieces = [
        (a, b)
        for (a, b), db in zip(pieces, _levels(samples, pieces, vad), strict=True)
        if db is not None and db >= QUIET_DB and voiced_share(samples, a, b) >= VOICED
    ]
    first = min((w["start"] for w in words), default=math.inf)
    last = max((w["end"] for w in words), default=-math.inf)
    for a, b in pieces:
        kind = "unheard_edge" if b <= first or a >= last else "unheard_gap"
        out.append(dict(kind=kind, start=a, end=b, weight=1.0, note=f"{b - a:.2f} s unheard"))
    return out


def _union(runs):
    out = []
    for a, b in sorted(runs):
        if out and a <= out[-1][1]:
            out[-1] = (out[-1][0], max(out[-1][1], b))
        else:
            out.append((a, b))
    return out


def _overlap(a, b, runs):
    return sum(max(0.0, min(b, y) - max(a, x)) for x, y in runs)


def voiced_frames(samples):
    """Per 60 ms window, 30 ms apart: its RMS level in dBFS and whether its normalized autocorrelation
    peaks above 0.5 at a pitch of 60-400 Hz."""
    width, hop = int(0.06 * RATE), int(0.03 * RATE)
    x = np.asarray(samples, dtype=np.float64)
    if len(x) < width:
        x = np.pad(x, (0, width - len(x)))
    frames = np.lib.stride_tricks.sliding_window_view(x, width)[::hop]
    level = 10 * np.log10(np.mean(frames**2, 1) + 1e-12)
    frames = frames - frames.mean(1, keepdims=True)
    r = np.fft.irfft(np.abs(np.fft.rfft(frames, 2 * width, axis=1)) ** 2, axis=1)[:, :width]
    r = r / np.maximum(r[:, :1], 1e-12)
    return level, r[:, RATE // 400 : RATE // 60].max(1) > 0.5


def audible_runs(samples, vad):
    """(start, end) seconds of the speech a listener hears: the VAD's speech, and in a take with less than
    AUDIBLE_BELOW_S of it also every voiced 30 ms frame at least AUDIBLE_DB loud (a word the VAD missed).
    The ASR's words are not used: it writes words over silence ("yeah" at -87 dBFS) and places them up
    to 0.35 s before the sound."""
    runs = speech_runs(vad)
    if samples is None or sum(b - a for a, b in runs) >= AUDIBLE_BELOW_S:
        return runs
    level, voiced = voiced_frames(samples)
    end = len(samples) / RATE
    return _union(
        runs + [(i * 0.03, min(end, i * 0.03 + 0.06)) for i in np.flatnonzero(voiced & (level >= AUDIBLE_DB))]
    )


def no_speech_spans(samples, vad):
    """Where a take without speech (less than NO_SPEECH_S audible) is silent: the take outside its audible
    runs; nothing on a take with speech, so the page never marks a place in front of a word."""
    duration = len(samples) / RATE
    runs = audible_runs(samples, vad)
    if sum(b - a for a, b in runs) >= NO_SPEECH_S:
        return []
    return [
        dict(start=a, end=b, note="no speech")
        for a, b in _uncovered([(0.0, duration)], runs)
        if b - a >= 0.05 or duration < 0.05
    ] or [dict(start=0.0, end=duration, note="no speech")]


def scored_words(pronunciation, vad, samples):
    """The pronunciation words with a score that the ASR heard as written (`transcript_error` false) and
    that were scored on sound: IN_SPEECH of the word in VAD speech, or SOUND_SHARE of its 30 ms frames
    within SILENT_DB of the take's speech (the VAD starts late, and the ASR's first word often starts at
    0.0 s and holds silence before the voice)."""
    if _get(pronunciation, "status") != "ok":
        return []
    runs = speech_runs(vad)
    words = [
        w
        for w in _get(pronunciation, "words") or []
        if not _get(w, "transcript_error")
        and _get(w, "score") is not None
        and _get(w, "start") is not None
        and _get(w, "end") is not None
    ]
    outside = [
        w
        for w in words
        if _overlap(_get(w, "start"), _get(w, "end"), runs) < IN_SPEECH * (_get(w, "end") - _get(w, "start"))
    ]
    if not outside:
        return words
    levels = _relative_levels(samples, [(_get(w, "start"), _get(w, "end")) for w in outside], vad)
    silent = {
        id(w)
        for w, db in zip(outside, levels, strict=True)
        if not len(db) or np.mean(db >= SILENT_DB) < SOUND_SHARE
    }
    return [w for w in words if id(w) not in silent]


# Per language, the sounds a foreign accent replaces: phone -> (the substitutes the phoneme recognizer
# hears, the share of the phone it hears as one of them in takes listeners kept). The recognizer hears
# them often in native speech too; an accent shows as the excess over that share, summed over a
# model's voice (one take holds too few of these phones).
ACCENT_LEAST_PHONES = 5
# A model's voice speaks with an accent when its excess per listed phone is this much above the median
# of all models on the same voice (a voice of fewer than ACCENT_LEAST_MODELS models: of all pairs of
# the language); the voice's own median takes out how hard the recognizer finds it. Every pair of the
# five models listeners kept most stays below (at most +0.046); 6 of 7 KittenTTS 2 clone voices are
# above. A single take is scored on its raw rate against the cut plus a typical voice median (0.03).
ACCENT_EXCESS = 0.055
ACCENT_LEAST_MODELS = 5
ACCENT_SWAP_RATE = ACCENT_EXCESS + 0.03
ACCENT_SWAPS = {
    "pl": {
        "ɨ": ({"e", "i", "ɪ", "ə"}, 0.78),
        "tɕ": ({"tʃ"}, 0.63),
        "ɕ": ({"ʃ"}, 0.78),
        "ʑ": ({"ʒ"}, 0.65),
        "dʑ": ({"dʒ"}, 0.25),
        "r": ({"ɹ", "ɾ"}, 0.01),
        "ɛ": ({"ə", "e"}, 0.68),
        "ɔ̃": ({"o", "ɔ"}, 0.74),
    }
}


def accent_swaps(scored, language) -> tuple[float, float] | None:
    """Over the `scored_words`: (heard swaps minus the native share, over the phones ACCENT_SWAPS
    lists; that count of phones), None for a language without a list."""
    swaps = ACCENT_SWAPS.get(language)
    if swaps is None:
        return None
    excess, phones = 0.0, 0
    for w in scored:
        expected, heard = (_get(w, "expected") or "").split(), (_get(w, "detected") or "").split()
        matcher = difflib.SequenceMatcher(a=expected, b=heard, autojunk=False)
        for tag, i1, i2, j1, j2 in matcher.get_opcodes():
            if tag not in ("equal", "replace"):
                continue
            for e, h in zip(expected[i1:i2], heard[j1:j2], strict=False):
                if e in swaps:
                    substitutes, native = swaps[e]
                    excess += (h in substitutes) - native
                    phones += 1
    return excess, float(phones)


def _pronunciation(scored):
    """Over the `scored_words`: the share scored below -2, the mean score. A word the ASR did not
    recognise holds phones of whatever was said there: a missing or garbled word, not an accent; a word
    the ASR placed in silence ("thanks" at 0.0-0.16 s before a voice that starts at 0.3 s) was scored on
    silence."""
    scored = [_get(w, "score") for w in scored]
    if not scored:
        return None, None
    return float(np.mean(np.array(scored) < -2)), float(np.mean(scored))


def word_values(text, words, vad, samples, pronunciation, language):
    """The word detector values of a take; None where the transcript cannot be judged (`events`).
    `spoken_s` is the seconds of audible speech (`audible_runs`)."""
    speech = speech_runs(vad)
    v = dict(speech_s=float(sum(b - a for a, b in speech)) if _get(vad, "status") == "ok" else None)
    audible = audible_runs(samples, vad)
    v["spoken_s"] = float(sum(b - a for a, b in audible)) if _get(vad, "status") == "ok" else None
    found = events(text, words, vad, samples)
    if found is None:
        return v

    def seconds(*kinds, step=0.0):
        return float(
            sum(max(0.0, e["end"] - e["start"] - step) * e["weight"] for e in found if e["kind"] in kinds)
        )

    def count(*kinds):
        return float(sum(e["kind"] in kinds for e in found))

    n = max(1, len(tokens(text)))
    v["extra_speech_s"] = seconds("extra", "replaced", step=ASR_STEP_S) + seconds("unheard_edge")
    v["missing_word_count"] = count("missing")
    v["repeated_word_count"] = count("repeat")
    v["filler_s"] = seconds("filler", "unheard_gap")
    scored = scored_words(pronunciation, vad, samples)
    low, _ = _pronunciation(scored)
    v["mispronounced_share"] = count("mispronounced", "replaced") / n + LOW_SCORE_WEIGHT * (low or 0.0)
    swaps = accent_swaps(scored, language)
    if swaps is not None:
        v["accent_swaps"], v["accent_swap_phones"] = swaps
        v["accent_swap_rate"] = swaps[0] / swaps[1] if swaps[1] >= ACCENT_LEAST_PHONES else None
    return v


SPAN_KINDS = {
    "extra_words": ("extra", "replaced", "unheard_edge"),
    "missing_words": ("missing", "partial"),
    "repeated_words": ("repeat",),
    "filler": ("filler", "unheard_gap"),
    "mispronunciation": ("mispronounced", "replaced"),
}


def word_spans(name, text, words, vad, samples, pronunciation):
    """Where the detector of failure `name` heard it, as dict(start, end, note)."""
    if name == "no_speech":
        return no_speech_spans(samples, vad)
    found = [
        e
        for e in events(text, words, vad, samples) or []
        if e["kind"] in SPAN_KINDS.get(name, ())
        and not (
            name == "extra_words"
            and e["kind"] in ("extra", "replaced")
            and e["end"] - e["start"] <= ASR_STEP_S + 1e-6
        )
    ]
    out = [
        dict(
            start=float(e["start"]),
            end=float(max(e["end"], e["start"] + 0.05)),
            note=f"{e['kind']}: {e['note']}",
        )
        for e in found
    ]
    if name in ("mispronunciation", "different_accent") and _get(pronunciation, "status") == "ok":
        out += [
            dict(
                start=_get(w, "start"), end=_get(w, "end"), note=f"{_get(w, 'word')}: {_get(w, 'score'):.1f}"
            )
            for w in scored_words(pronunciation, vad, samples)
            if _get(w, "score") < -2
        ]
    return sorted(out, key=lambda s: s["start"])


def phone_error_rate(pronunciation):
    pairs = [(_get(w, "expected"), _get(w, "detected")) for w in _get(pronunciation, "words") or []]
    pairs = [(e.split(), x.split()) for e, x in pairs if e and x]
    return (
        sum(edit_distance(e, x) for e, x in pairs) / max(1, sum(len(e) for e, _ in pairs)) if pairs else None
    )
