"""Transcript normalization and word matching over Parakeet timestamps."""

import re
import unicodedata
from collections.abc import Iterator
from decimal import Decimal, InvalidOperation


def tokens(text):
    return re.findall(r"[^\W_]+", text.casefold(), re.UNICODE)


def match_words(expected, actual):
    previous = list(range(len(actual) + 1))
    moves = []
    for i, left in enumerate(expected, 1):
        current, row = [i], [2]
        for j, right in enumerate(actual, 1):
            costs = (
                previous[j - 1] + (left != right),
                current[-1] + 1,
                previous[j] + 1,
            )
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
    if language == "pl" and hour:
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
    if language == "en" and re.fullmatch(r"\d+(?:st|nd|rd|th)", raw):
        return [num2words(int(raw[:-2]), lang=language, to="ordinal")]
    if ":" in raw:
        clock = re.fullmatch(r"([01]?\d|2[0-3]):([0-5]\d)", raw)
        if not clock:
            return [raw]
        return _time_forms(int(clock[1]), int(clock[2]), language)
    raw = re.sub(r"(?<=\d)[ ,](?=\d{3}(?:\D|$))", "", raw)
    raw = raw.replace(",", ".")
    try:
        number = Decimal(raw)
    except InvalidOperation:
        return [raw]
    if currency:
        money = num2words(str(number), lang=language, to="currency", currency=currency)
        phrase = money.replace(", ", " i " if language == "pl" else " and ")
        forms = [phrase]
        if number == int(number):
            forms.insert(0, money.split(", ")[0])
        if language == "en":
            forms.append(phrase.replace(" and ", " "))
            forms += [re.sub(r"\beuro\b", "euros", v) for v in forms]
            forms = [v.replace("hundred and ", "hundred ") for v in forms] + forms
        return list(dict.fromkeys(forms))
    forms = [num2words(str(number), lang=language)]
    # Parakeet writes a spoken time as "8.05" or "805", and a spoken "zero five" as "05".
    clock = re.fullmatch(r"(\d{1,2})\.?(\d{2})", raw)
    if clock and int(clock[1]) < 24 and int(clock[2]) < 60:
        forms += _time_forms(int(clock[1]), int(clock[2]), language)
    zeros = len(raw) - len(raw.lstrip("0")) if raw.isdigit() else 0
    if 0 < zeros < len(raw):
        forms += [" ".join([zero] * zeros + [forms[0]]) for zero in ("zero", "oh")[: 1 + (language == "en")]]
    # num2words has no Polish ordinal for zero.
    if number == int(number) and (number or language != "pl"):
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
    return list(dict.fromkeys(forms))


def _expanded_words(words: list[str], expected: list[str], language: str) -> Iterator[tuple[str, int, int]]:
    """Yield each spoken word, the first source token and how many source tokens it spans."""
    at, i = 0, 0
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
        try:
            forms = _number_forms(numeral, language, currency)
        except (ArithmeticError, LookupError, NotImplementedError, ValueError):
            # Unsupported currencies and out-of-range ASR numerals still count
            # as heard tokens. Do not lose the recording or its batch.
            forms = [numeral]
        variants = [tokens(v) for v in forms]
        matches = [
            (abs(j - at), -len(v), v)
            for v in variants
            for j in range(len(expected) - len(v) + 1)
            if expected[j : j + len(v)] == v
        ]
        return (min(matches, key=lambda item: item[:2])[2] if matches else variants[0]), bool(matches)

    while i < len(words):
        raw = words[i].strip('.,!?;:…“”"').casefold()
        if language == "pl" and raw == "dva" and "dwa" in expected and "dva" not in expected:
            raw = "dwa"
        consume, chosen = 1, []
        if re.fullmatch(numeral, raw):
            following = words[i + 1].strip(".,!?;:").casefold() if i + 1 < len(words) else ""
            currency = {"€": "EUR", "$": "USD", "£": "GBP"}.get(raw[:1]) or currencies.get(following)
            # A reference may use spaces as thousands separators. In the ASR
            # output join such tokens only when the spoken reference agrees.
            if re.fullmatch(r"\d{1,3}", raw) and re.fullmatch(r"\d{3}", following):
                grouped, found = spoken(f"{raw} {following}", at)
                if found or not expected:
                    chosen, consume = grouped, 2
            if currency and following in currencies:
                consume = 2
            if not chosen:
                chosen = spoken(raw, at, currency)[0]
        else:
            # A numeral glued to letters ("ósmej05", "ósmej.05") is a word of its own.
            for part in re.findall(r"\d+(?:[.,:]\d+)*|\D+", raw):
                chosen += spoken(part, at + len(chosen))[0] if part[0].isdigit() else tokens(part)
        for word in chosen:
            yield word, i, consume
        at += len(chosen)
        i += consume


def normalized_tokens(text: str, language: str, expected: list[str] | None = None) -> list[str]:
    words = unicodedata.normalize("NFC", text).split()
    return [word for word, _, _ in _expanded_words(words, expected or [], language)]


def normalize_words(words, reference, language):
    """Preserve the time span of each original token or grouped numeral."""
    expected = normalized_tokens(reference, language)
    values = [unicodedata.normalize("NFC", item["word"]) for item in words]
    return [
        {
            "word": word,
            "start": words[i]["start"],
            "end": words[i + span - 1]["end"],
            "source": i,
            "span": span,
        }
        for word, i, span in _expanded_words(values, expected, language)
    ]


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
