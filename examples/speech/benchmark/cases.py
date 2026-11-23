"""Independent Polish and English benchmark cases."""

import json
from pathlib import Path

CORPUS_PATH = Path(__file__).parent / "data" / "corpus.json"


def cases(suite, lang="pl"):
    if suite not in ("smoke", "full", "length"):
        raise ValueError("suite must be smoke, full or length")
    if lang == "both":
        return cases(suite, "pl") + cases(suite, "en")
    if lang not in ("pl", "en"):
        raise ValueError("lang must be pl, en or both")
    corpus = json.loads(CORPUS_PATH.read_text())
    entries = corpus["cases"]
    if len({row["category"] for row in entries}) != len(entries):
        raise ValueError("Corpus categories must be unique")
    for language in ("pl", "en"):
        texts = [row[language] for row in entries]
        if any(not isinstance(text, str) or not text.strip() for text in texts):
            raise ValueError("Every case needs a nonempty PL/EN translation pair")
        if len(set(texts)) != len(texts):
            raise ValueError("Corpus texts must be unique within each language")
        if any(any(char.isdecimal() or char in "%€$£¥+=<>#@&/\\*°" for char in text) for text in texts):
            raise ValueError("Corpus numbers and symbols must be written in spoken form")
        for row in entries:
            if "length_target" in row and abs(len(row[language]) - row["length_target"]) > 10:
                raise ValueError("Length cases must be within ten characters of their target")
    rows = []
    for entry in entries:
        if suite not in entry["suites"]:
            continue
        category, text = entry["category"], entry[lang]
        row = dict(
            case_id=f"{lang}:{category}:neutral",
            language=lang,
            category=category,
            text=text,
            spoken_text=text,
            style="neutral",
            expected_expression=category.removeprefix("expressive_")
            if category.startswith("expressive_")
            else "text_appropriate",
            text_length=len(text),
        )
        row.update({key: entry[key] for key in ("length_target", "text_family") if key in entry})
        rows.append(row)
    return rows
