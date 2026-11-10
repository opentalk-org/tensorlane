"""Transcript normalization and word matching over Parakeet timestamps."""

import re
from decimal import Decimal


def tokens(text):
    return re.findall(r"[^\W_]+", text.casefold(), re.UNICODE)


def match_words(expected, actual):
    previous = list(range(len(actual) + 1))
    moves = []
    for i, left in enumerate(expected, 1):
        current, row = [i], [2]
        for j, right in enumerate(actual, 1):
            costs = (previous[j - 1] + (left != right), current[-1] + 1, previous[j] + 1)
            move = min(range(3), key=costs.__getitem__)
            current.append(costs[move])
            row.append(move)
        moves.append(row)
        previous = current
    i, j, matched = len(expected), len(actual), {}
    while i and j:
        move = moves[i - 1][j]
        if move == 0:
            if expected[i - 1] == actual[j - 1]:
                matched[i - 1] = j - 1
            i, j = i - 1, j - 1
        elif move == 1:
            j -= 1
        else:
            i -= 1
    return matched


def _ordinal_genitive(text):
    return " ".join(
        w[:-1] + ("iego" if w.endswith("i") else "ego") if w.endswith(("i", "y")) else w for w in text.split()
    )


def _number_forms(raw, language, currency=None):
    from num2words import num2words

    raw = raw.strip(".,!?:;€$£")
    if ":" in raw:
        hour, minute = (int(v) for v in raw.split(":", 1))
        h, m = num2words(hour, lang=language), num2words(minute, lang=language)
        if language == "pl":
            ordinal = num2words(hour, lang="pl", to="ordinal")
            h = " ".join(
                w[:-1] + ("iej" if w.endswith("i") else "ej") if w.endswith(("y", "i")) else w
                for w in ordinal.split()
            )
        return [
            f"{h} {'zero ' if language == 'pl' and minute < 10 else 'oh ' if language == 'en' and minute < 10 else ''}{m}",
            f"{h} {m}",
        ]
    raw = re.sub(r"(?<=\d)[ ,](?=\d{3}(?:\D|$))", "", raw)
    raw = raw.replace(",", ".")
    try:
        number = Decimal(raw)
    except Exception:
        return [raw]
    if currency:
        phrase = num2words(str(number), lang=language, to="currency", currency=currency)
        phrase = phrase.replace(", ", " i " if language == "pl" else " and ")
        forms = [phrase]
        if number == int(number):
            whole = num2words(str(number), lang=language, to="currency", currency=currency).split(", ")[0]
            forms.insert(0, whole)
        if language == "en":
            forms += [re.sub(r"\beuro\b", "euros", phrase), phrase.replace(" and ", " ")]
            forms += [re.sub(r"\beuro\b", "euros", v) for v in forms[:]]
        if language == "en":
            forms += [v.replace("hundred and ", "hundred ") for v in forms[:]]
        if language == "en":
            forms = [v.replace("hundred and ", "hundred ") for v in forms] + forms
        return forms
    forms = [num2words(str(number), lang=language)]
    if number == int(number):
        n = int(number)
        ordinal = num2words(n, lang=language, to="ordinal")
        forms.append(_ordinal_genitive(ordinal) if language == "pl" else ordinal)
        if 2000 < n < 2100:
            if language == "pl":
                forms.append("dwa tysiące " + _ordinal_genitive(num2words(n - 2000, lang="pl", to="ordinal")))
            else:
                forms.append(num2words(n // 100, lang="en") + " " + num2words(n % 100, lang="en"))
    if language == "en":
        forms += [v.replace(" and ", " ") for v in forms[:]]
    return forms


def normalize_words(words, reference, language):
    expected = tokens(reference)
    output, i = [], 0
    currencies = {
        "euro": "EUR",
        "euros": "EUR",
        "eur": "EUR",
        "dollars": "USD",
        "dollar": "USD",
        "pounds": "GBP",
        "zł": "PLN",
        "złotych": "PLN",
    }
    while i < len(words):
        w = words[i]
        raw = w["word"].strip('.,!?;:…“”"')
        end, consume = w["end"], 1
        if re.fullmatch(r"[€$£]?\d+(?:[.,:]\d+)*(?:st|nd|rd|th)?", raw):
            next_word = words[i + 1]["word"].strip(".,!?;:").casefold() if i + 1 < len(words) else ""
            currency = {"€": "EUR", "$": "USD", "£": "GBP"}.get(raw[:1]) or currencies.get(next_word)
            if currency and next_word in currencies:
                consume, end = 2, words[i + 1]["end"]
            forms = _number_forms(re.sub(r"(st|nd|rd|th)$", "", raw), language, currency)
            variants = [tokens(v) for v in forms]
            # Select among equivalent spoken renderings; a wrong numeric value remains wrong.
            matches = [
                (abs(j - len(output)), -len(v), v)
                for v in variants
                for j in range(len(expected) - len(v) + 1)
                if expected[j : j + len(v)] == v
            ]
            chosen = min(matches, key=lambda item: item[:2])[2] if matches else variants[0]
        else:
            chosen = tokens(raw)
        output.extend(dict(word=v, start=w["start"], end=end) for v in chosen)
        i += consume
    return output


def transcript_marks(hypothesis, normalization_reference, reference, language):
    """Word errors per whitespace token of `hypothesis`, as the scorer counts them.

    Returns one entry per token plus a last one for the end of the transcript, each
    `dict(expected=..., missing=[...])`: `expected` is None for a correct token, the
    expected words it replaces, or "" for a token that is not in the reference;
    `missing` lists the reference words absent before the token.
    """
    raw = [
        dict(word=m.group().strip('.,!?;:…“”"'), start=i, end=i + 1)
        for i, m in enumerate(re.finditer(r"\S+", hypothesis))
    ]
    heard = normalize_words(raw, normalization_reference, language)
    expected = tokens(reference)
    matched = match_words(expected, [w["word"] for w in heard])
    marks = [dict(expected=None, missing=[]) for _ in range(len(raw) + 1)]
    anchors = sorted(matched.items()) + [(len(expected), len(heard))]
    i = j = 0
    for stop_i, stop_j in anchors:
        absent, extra = expected[i:stop_i], heard[j:stop_j]
        for n, word in enumerate(extra):
            replaced = absent[n] if n < len(absent) else ""
            for token in range(word["start"], word["end"]):
                previous = marks[token]["expected"]
                marks[token]["expected"] = " ".join(v for v in (previous, replaced) if v)
        if len(absent) > len(extra):
            token = heard[stop_j]["start"] if stop_j < len(heard) else len(raw)
            marks[token]["missing"] += absent[len(extra) :]
        i, j = stop_i + 1, stop_j + 1
    return marks


def interval_union(intervals):
    merged = []
    for start, end in sorted(intervals):
        if end <= start:
            continue
        if merged and start <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(end, merged[-1][1]))
        else:
            merged.append((start, end))
    return merged


def aligned_speech_duration(audio, rate, words):
    import librosa
    import numpy as np

    if not len(audio) or np.max(np.abs(audio)) < 1e-5:
        return 0.0
    speech = librosa.effects.split(audio, top_db=35, frame_length=1024, hop_length=160) / rate
    aligned = interval_union((max(0.0, w["start"]), min(len(audio) / rate, w["end"])) for w in words)
    return float(sum(max(0.0, min(b, d) - max(a, c)) for a, b in aligned for c, d in speech))
