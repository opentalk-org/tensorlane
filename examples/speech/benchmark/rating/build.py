"""Builds the rating page's data from the published model pages of a benchmark site.

`python build.py SITE` reads `SITE/<model>/index.html` of every model the site lists and writes
`SITE/rating/`: the page, `pairs.json` (every model × voice pair with a take to play) and one file
per pair under `takes/`, which `pairs.json` names (its takes, with audio paths relative to the
rating page).
"""

import hashlib
import json
import re
import shutil
import sys
from pathlib import Path

DATA = re.compile(r'<script id="benchmark-data" type="application/json">(.*?)</script>', re.S)


def page_data(page: Path) -> dict:
    return json.loads(DATA.search(page.read_text()).group(1))


def num(value, digits):
    return None if value is None else round(value, digits)


def timed(words):
    return [[w["word"], num(w["start"], 2), num(w["end"], 2)] for w in words or []]


def mean_scores(takes, score):
    """The pair's benchmark score (the report's Score column) and its mean UTMOSv2, WER and voice
    similarity over its generated takes."""
    out = {} if score is None else {"Score": round(score, 3)}
    for name in ("UTMOSv2", "WER", "Voice sim"):
        values = [t["stats"][name] for t in takes if t["ok"] and t["stats"][name] is not None]
        if values:
            out[name] = round(sum(values) / len(values), 3)
    return out


def build(site: Path) -> None:
    out = site / "rating"
    shutil.rmtree(out / "takes", ignore_errors=True)
    (out / "takes").mkdir(parents=True)
    pages = page_data(site / "index.html")["run"]["model_pages"]
    pairs = []
    for page in pages:
        if not page.get("available"):
            continue
        model = page["id"]
        data = page_data(site / model / "index.html")

        def url(path, model=model):
            return path and f"../{model}/{path}"

        speakers = {s["id"]: s for s in data["run"]["speakers"]}
        takes_by_id = {s["id"]: s for s in data["samples"]}
        grouped = {}
        for s in data["samples"]:
            grouped.setdefault((s["speaker"], s["language"]), []).append(s)
        score_of = {
            (r["speaker"], r["language"]): r.get("score")
            for r in data["run"].get("voice_comparison", [])
            if r["model"] == page["label"]
        }
        for (speaker_id, language), samples in grouped.items():
            speaker = speakers.get(speaker_id, {})
            built_in = bool(speaker.get("adapter"))
            key = f"{model}|{speaker_id}@{language}"
            # A voice's reference: its recording; a built-in voice without one has its own take of
            # the language's two-sentence text, as the report picked it, else its first such take.
            refs = [
                dict(
                    audio=url(r["audio"]),
                    text=r.get("text"),
                    asr=r.get("asr_transcript"),
                    words=timed(r.get("asr_words")),
                )
                for r in speaker.get("references", [])
                if r.get("audio")
            ][:1]
            if built_in and not refs:
                own = sorted({s.get("own_reference") for s in samples} - {None}) or [
                    min(
                        (
                            s
                            for s in samples
                            if s["case_id"] == f"{language}:two_sentences:neutral" and s.get("audio")
                        ),
                        key=lambda s: s["seed"],
                        default={},
                    ).get("id")
                ]
                refs = [
                    dict(
                        audio=url(t["audio"]),
                        text=t["text"],
                        asr=t.get("asr_transcript"),
                        words=timed(t.get("asr_words")),
                    )
                    for t in (takes_by_id.get(i, {}) for i in own if i)
                    if t.get("audio")
                ]
            takes = []
            for s in samples:
                m = s.get("metrics") or {}
                failed = [k for k, c in (s.get("criteria") or {}).items() if c.get("failed") is True]
                takes.append(
                    dict(
                        id=s["id"],
                        case=s["case_id"],
                        category=s["category"],
                        text=s["text"],
                        seed=s["seed"],
                        ok=s["status"] == "ok" and bool(s.get("audio")),
                        error=s.get("error"),
                        audio=url(s.get("audio")),
                        duration=num(m.get("duration_s"), 2),
                        asr=s.get("asr_transcript"),
                        words=timed(s.get("asr_words")),
                        stats={
                            "UTMOSv2": num(m.get("utmosv2"), 3),
                            "WER": num(m.get("wer"), 3),
                            "CER": num(m.get("cer"), 3),
                            "Voice sim": num(m.get("voice_similarity"), 3),
                            "Phonemes/s": num(m.get("phonemes_per_second"), 2),
                            "F0 (Hz)": num(m.get("f0_mean_hz"), 1),
                        },
                        failed=failed,
                    )
                )
            if not any(t["ok"] for t in takes):
                continue
            file = f"takes/{hashlib.sha256(key.encode()).hexdigest()[:20]}.json"
            (out / file).write_text(
                json.dumps(dict(refs=refs, takes=takes), ensure_ascii=False, separators=(",", ":"))
            )
            pairs.append(
                dict(
                    key=key,
                    file=file,
                    model=model,
                    model_label=page["label"],
                    voice=speaker_id,
                    voice_label=re.sub(
                        r" · [a-f0-9]{5}$", "", speaker.get("name") or speaker_id.split(":")[-1]
                    ),
                    language=language,
                    built_in=built_in,
                    takes=sum(t["ok"] for t in takes),
                    failed_takes=sum(not t["ok"] for t in takes),
                    scores=mean_scores(takes, score_of.get((speaker_id, language))),
                )
            )
    (out / "pairs.json").write_text(json.dumps(pairs, ensure_ascii=False, separators=(",", ":")))
    shutil.copyfile(Path(__file__).with_name("index.html"), out / "index.html")
    print(f"{len(pairs)} pairs of {len({p['model'] for p in pairs})} models -> {out}")


if __name__ == "__main__":
    build(Path(sys.argv[1]))
