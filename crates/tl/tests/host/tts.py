"""Exercise all presets. Supply released Amy weights to execute synthesis."""
import argparse
from io import BytesIO
import json
import math
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tomllib
import wave

sys.path.insert(0, str(Path(__file__).resolve().parents[4] / "py/tests"))
import tensorlane as tl  # noqa: E402
from sdk_project import finish  # noqa: E402

from workloads import project


def score(db, graph, with_heart):
    planned = {"sanotts_amy": 17}
    if with_heart:
        planned["sanotts_heart_nano"] = 34
    for preset, report in [
        ("accuracy", "accuracy.tlane:wer"),
        ("quality", "leaderboard.tlane:leaderboard"),
        ("comparison", "report.tlane:comparison"),
    ]:
        finish(db.run(preset))
        entries = db.sql(f'SELECT * FROM "{graph}/{report}"').all()
        assert len(entries) == len(planned), entries
        assert {e["provider"]: e["planned"] for e in entries} == planned
        for row in entries:
            assert row["scored"] == row["planned"]
            assert math.isfinite(row["wer"]) and math.isfinite(row["cer"])
            if preset != "accuracy":
                assert row["missing_count"] == 0
                assert math.isfinite(row["utmos"]) and math.isfinite(row["nisqa"])
                assert row["similarity_count"] == (17 if row["provider"] == "sanotts_amy" else 0)
            if preset == "comparison":
                assert row["latency_p50_s"] is None and row["rtf"] is None
        assert finish(db.run(preset))["leases"] == 0
        print("Released scoring", preset, planned, flush=True)

    rubric = db.table(f"{graph}/accuracy.tlane:corrections")
    rubric.upsert(dict(prompt_id="en:one_word", expected="several different words"))
    finish(db.run("accuracy"))
    assert finish(db.run("audio"))["leases"] == 0
    assert finish(db.run(f"{graph}/accuracy.tlane:transcripts"))["leases"] == 0


def exercise(project, amy, heart=None, reference=None):
    source = Path(__file__).resolve().parents[4]
    bench = Path("pipelines/tts-benchmark")
    shutil.copyfile(source / "tl.toml", project / "tl.toml")
    shutil.copytree(
        source / bench, project / bench,
        ignore=shutil.ignore_patterns(".*", "tests", "__pycache__", "*.pyc"),
    )
    db = tl.connect(project)
    subprocess.run([os.environ.get("TL_BIN", "tl"), "check", "--codegen", "--update-lock"], cwd=project, check=True)
    graph = bench / "graph"
    variants = db.table(f"{graph}/inputs.tlane:variants")
    variants.upsert(dict(
        variant_id="blocked", provider="beetle", revision="r0", language="en",
        mode="builtin", speaker="x", voice_id=None, weights=b"unused",
        reference_audio=None, reference_text=None, target_audio=None,
    ))
    presets = tomllib.loads((project / "tl.toml").read_text())["run"]
    assert set(presets) == {"coverage", "audio", "accuracy", "quality", "comparison", "listening"}
    for preset, config in presets.items():
        result = finish(db.run(preset))
        print(preset, result["leases"], flush=True)
        for target in config["targets"]:
            if target.endswith(":coverage"):
                counts, = db.sql(
                    f'SELECT COUNT(*) AS n, sum(supplied) AS supplied, '
                    f'sum(eligible_count) AS eligible FROM "{target}"'
                ).all()
                assert counts == {"n": 82, "supplied": 1, "eligible": 0}, counts
            elif target.endswith(":excluded"):
                assert db.sql(f'SELECT exclusion FROM "{target}"').all() == [{"exclusion": "blocked"}]
            else:
                assert db.sql(f'SELECT count(*) AS n FROM "{target}"').all() == [{"n": 0}], target

    # A 52-byte inline WAV must never be treated as a storage descriptor.
    content = BytesIO()
    with wave.open(content, "wb") as stream:
        stream.setparams((1, 2, 8000, 0, "NONE", ""))
        stream.writeframes(bytes(8))
    assert len(content.getvalue()) == 52
    variants.upsert(dict(
        variant_id="selected", provider="sanotts_amy", revision="r1", language="en",
        mode="builtin", speaker="x", voice_id=None, weights=db.files.put(amy) if amy else b"",
        reference_audio=None, reference_text=None, target_audio=db.files.put(reference) if reference else content.getvalue(),
    ))
    requests = f"{graph}/inputs.tlane:requests"
    finish(db.run(requests))
    assert db.sql(
        f'SELECT variant_id, seed, count(*) AS prompts FROM "{requests}" GROUP BY variant_id, seed'
    ).all() == [{"variant_id": "selected", "seed": 17, "prompts": 17}]
    assert finish(db.run(requests))["leases"] == 0
    if amy is not None:
        takes = f"{graph}/synthesis.tlane:takes"
        finish(db.run("audio"))
        finish(db.run(takes))
        stats, = db.sql(
            f'SELECT COUNT(*) AS clips, COUNT(DISTINCT prompt_id) AS prompts, '
            f'MIN(duration_s) AS shortest, MIN(sample_rate) AS hz FROM "{takes}" '
            "WHERE variant_id = 'selected' AND seed = 17"
        ).all()
        assert stats["clips"] == stats["prompts"] == 17 and stats["shortest"] > 0
        assert stats["hz"] == 22050
        assert finish(db.run("audio"))["leases"] == 0
        print("Released Amy synthesis", stats, flush=True)
    if heart is not None:
        variants.upsert(dict(
            variant_id="heart", provider="sanotts_heart_nano", revision="r1", language="en",
            mode="builtin", speaker="y", voice_id="af_heart", weights=db.files.put(heart),
            reference_audio=None, reference_text=None, target_audio=None,
        ))
        finish(db.run(takes))
        hz = int(json.loads((heart / "meta.json").read_text())["sample_rate"])
        stats = db.sql(
            f'SELECT seed, COUNT(DISTINCT prompt_id) AS n, MIN(sample_rate) AS hz FROM "{takes}" '
            "WHERE variant_id='heart' AND duration_s > 0 GROUP BY seed ORDER BY seed"
        ).all()
        assert stats == [dict(seed=seed, n=17, hz=hz) for seed in [17, 43]], stats
        ballots = db.table(f"{graph}/listening.tlane:votes")
        match = dict(sequence=1, dimension="naturalness", prompt_id="en:one_word",
                     a="selected", seed_a=17, b="heart", seed_b=43, choice="a")
        ballots.upsert([dict(match, vote_id="valid"), dict(match, vote_id="missing", seed_a=43)])
        finish(db.run("listening"))
        ratings = f"{graph}/listening.tlane:ratings"
        assert db.sql(f'SELECT entrant, games, rating FROM "{ratings}" ORDER BY entrant').all() == [
            dict(entrant="heart", games=1, rating=1488.0),
            dict(entrant="selected", games=1, rating=1512.0),
        ]
        assert finish(db.run("audio"))["leases"] == 0
        assert finish(db.run("listening"))["leases"] == 0
        print("Released Heart-Nano synthesis and fixture ballots", stats, flush=True)
    if reference is not None:
        score(db, graph, heart is not None)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--amy", type=Path, help="directory containing the Amy manifest and weights")
    parser.add_argument("--heart", type=Path, help="add Heart-Nano inference and fixture ballots to --amy")
    parser.add_argument("--score", type=Path, metavar="REFERENCE_WAV",
                        help="score Amy with held-out speech and installed scoring checkpoints")
    args = parser.parse_args()
    if args.score is not None and (args.amy is None or not args.score.is_file()):
        parser.error("--score requires --amy and a held-out WAV file")
    if args.amy is not None and not (args.amy / "manifest.json").is_file():
        parser.error("--amy requires a local Amy voice directory")
    if args.heart is not None and (args.amy is None or not (args.heart / "meta.json").is_file()):
        parser.error("--heart requires --amy and a local Heart-Nano voice directory")
    with project() as root:
        exercise(root, args.amy, args.heart, args.score)
