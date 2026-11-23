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


def _time_forms(hour, minute, language):
    from num2words import num2words

    h, m = num2words(hour, lang=language), num2words(minute, lang=language)
    if language == "pl":
        ordinal = num2words(hour, lang="pl", to="ordinal")
        h = " ".join(
            w[:-1] + ("iej" if w.endswith("i") else "ej") if w.endswith(("y", "i")) else w
            for w in ordinal.split()
        )
    zero = ("zero " if language == "pl" else "oh ") if minute < 10 else ""
    return [f"{h} {zero}{m}", f"{h} {m}"]


def _number_forms(raw, language, currency=None):
    from num2words import num2words

    raw = raw.strip(".,!?:;€$£")
    if ":" in raw:
        hour, minute = (int(v) for v in raw.split(":", 1))
        return _time_forms(hour, minute, language)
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
    # Parakeet writes a spoken time as "8.05" or "805", and a spoken "zero five" as "05".
    clock = re.fullmatch(r"(\d{1,2})\.?(\d{2})", raw)
    if clock and int(clock[1]) < 24 and int(clock[2]) < 60:
        forms += _time_forms(int(clock[1]), int(clock[2]), language)
    zeros = len(raw) - len(raw.lstrip("0")) if raw.isdigit() else 0
    if 0 < zeros < len(raw):
        forms += [" ".join([zero] * zeros + [forms[0]]) for zero in ("zero", "oh")[: 1 + (language == "en")]]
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
    numeral = r"[€$£]?\d+(?:[.,:]\d+)*(?:st|nd|rd|th)?"

    def spoken(numeral, at, currency=None):
        # Select among equivalent spoken renderings; a wrong numeric value remains wrong.
        variants = [tokens(v) for v in _number_forms(numeral, language, currency)]
        matches = [
            (abs(j - at), -len(v), v)
            for v in variants
            for j in range(len(expected) - len(v) + 1)
            if expected[j : j + len(v)] == v
        ]
        return (min(matches, key=lambda item: item[:2])[2] if matches else variants[0]), bool(matches)

    while i < len(words):
        w = words[i]
        raw = w["word"].strip('.,!?;:…“”"')
        if language == "pl":
            # Polish spells no word with "v": Parakeet's "dva" is "dwa".
            raw = raw.casefold().replace("v", "w")
        end, consume, chosen = w["end"], 1, []
        if re.fullmatch(numeral, raw):
            following = words[i + 1]["word"].strip(".,!?;:").casefold() if i + 1 < len(words) else ""
            currency = {"€": "EUR", "$": "USD", "£": "GBP"}.get(raw[:1]) or currencies.get(following)
            # "8 462" is one number when the reference reads it as one.
            grouped, found = (
                spoken(f"{raw} {following}", len(output))
                if re.fullmatch(r"\d{1,3}", raw) and re.fullmatch(r"\d{3}", following)
                else (None, False)
            )
            if found or (currency and following in currencies):
                consume, end = 2, words[i + 1]["end"]
            chosen = (
                grouped if found else spoken(re.sub(r"(st|nd|rd|th)$", "", raw), len(output), currency)[0]
            )
        else:
            # A numeral glued to letters ("ósmej05", "ósmej.05") is a word of its own.
            for part in re.findall(r"\d+(?:[.,:]\d+)*|\D+", raw):
                chosen += spoken(part, len(output) + len(chosen))[0] if part[0].isdigit() else tokens(part)
        output.extend(dict(word=v, start=w["start"], end=end, source=i, span=consume) for v in chosen)
        i += consume
    return output


def word_errors(expected, heard):
    """The errors of a minimum-edit alignment of two word lists, as
    `(heard index, expected word, before)`: a heard word that replaces `expected` (None:
    the reference lacks it), or, with no heard index, a reference word missing before the
    heard word `before`."""
    matched = match_words(expected, heard)
    errors, i, j = [], 0, 0
    for stop_i, stop_j in [*sorted(matched.items()), (len(expected), len(heard))]:
        absent = expected[i:stop_i]
        for n, index in enumerate(range(j, stop_j)):
            errors.append((index, absent[n] if n < len(absent) else None, None))
        errors.extend((None, word, stop_j) for word in absent[stop_j - j :])
        i, j = stop_i + 1, stop_j + 1
    return errors


def word_marks(errors, words, count):
    """`word_errors` over normalized `words`, placed on the transcript's `count` words
    (`types.WordMark` fields)."""
    marks = {}
    for heard, expected, before in errors:
        if heard is None:
            at = words[before]["source"] if before < len(words) else count
            marks.setdefault(at, dict(word=at, expected=None, missing=[]))["missing"].append(expected)
            continue
        source = words[heard]
        for at in range(source["source"], source["source"] + source["span"]):
            mark = marks.setdefault(at, dict(word=at, expected=None, missing=[]))
            mark["expected"] = " ".join(v for v in (mark["expected"], expected) if v)
    return [marks[at] for at in sorted(marks)]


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


def aligned_speech_duration(speech, duration, words):
    """Seconds of the non-silent intervals `speech` that the words cover."""
    aligned = interval_union((max(0.0, w["start"]), min(duration, w["end"])) for w in words)
    return float(sum(max(0.0, min(b, d) - max(a, c)) for a, b in aligned for c, d in speech))
