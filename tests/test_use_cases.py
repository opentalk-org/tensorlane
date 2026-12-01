"""Scaled happy stories from docs/invariants.md, through the public API over fakes."""

import dataclasses
import os
from collections.abc import Iterator

import pytest

import fieldgraph as fg

pytestmark = pytest.mark.mvp(5)


def note(log: str, line: str) -> None:
    with open(log, "a") as f:
        f.write(line + "\n")


def calls(log: str) -> list[str]:
    return sorted(open(log).read().split()) if os.path.exists(log) else []


def ok(job):
    assert job.wait(60).status == "succeeded", job.status
    return job


def scrape(query: str, log: str) -> Iterator[dict]:
    note(log, f"scrape:{query}")
    for i in range(2):
        yield {"id": f"{query}{i}", "url": f"yt/{query}{i}"}


def download(url: str, log: str) -> str:
    note(log, f"download:{url}")
    return f"audio of {url}"


def transcribe(audio: str, log: str) -> str:
    note(log, f"transcribe:{audio.split('/')[-1]}")
    return f"{audio.split('/')[-1]} said hello world"


def cut(text: str, log: str) -> Iterator[dict]:
    note(log, f"cut:{text.split()[0]}")
    for i, word in enumerate(text.split()[-2:]):
        yield {"text": f"{text.split()[0]}:{word}", "n": i}


def score_v1(text: str, log: str) -> float:
    note(log, f"score:{text}")
    return float(len(text))


def score_v2(text: str, log: str) -> float:
    note(log, f"score2:{text}")
    return float(len(text)) / 2


def test_speech_pipeline_recomputes_only_what_changed(p, tmp_path):
    log = str(tmp_path / "log")
    queries = p.table("queries", [{"id": "q1", "query": "a"}])
    videos = p.table("videos", fg.op(scrape)(queries.query, log))
    videos["audio"] = fg.op(download)(videos.url, log)
    videos["text"] = fg.op(transcribe)(videos.audio, log)
    parts = p.table("parts", fg.op(cut)(videos.text, log))
    parts["score"] = fg.op(score_v1, name="score")(parts.text, log)
    ok(p.run(videos, parts))  # a table selects its rows and its computed columns
    assert len(calls(log)) == 1 + 2 + 2 + 2 + 4
    queries.append([{"id": "q2", "query": "b"}])  # a new dataset
    before = calls(log)
    ok(p.run(videos, parts))
    new = [c for c in calls(log) if c not in before]
    assert new == sorted(
        ["scrape:b", "download:yt/b0", "download:yt/b1", "transcribe:b0", "transcribe:b1", "cut:b0", "cut:b1"]
        + [f"score:{v}:{w}" for v in ("b0", "b1") for w in ("hello", "world")]
    ), "only the new dataset's rows run"
    queries.update("q2", query="c")  # an edited row
    before = calls(log)
    ok(p.run(videos, parts))
    new = [c for c in calls(log) if c not in before]
    assert {c.split(":")[0] for c in new} == {"scrape", "download", "transcribe", "cut", "score"}
    assert all(":c" in c or ":yt/c" in c for c in new), f"only the edited row's branch runs: {new}"
    assert p.sql("SELECT count(*) AS n FROM parts").to_pylist() == [{"n": 8}], "b's parts are gone"
    parts["score"] = fg.op(score_v2, name="score")(parts.text, log)  # a new scorer
    before = len(calls(log))
    ok(p.run(videos, parts))
    assert [c.split(":")[0] for c in calls(log)].count("score2") == 8 and len(calls(log)) == before + 8


@dataclasses.dataclass
class Weights:
    n: int = 0
    total: int = 0


START = Weights()


def prepare(x: int) -> int:
    return 10 * x


def train(samples: Iterator[int], log: str, w: Weights = START) -> Iterator[dict | Weights]:
    note(log, f"start:{w.n}")
    for s in samples:
        note(log, f"read:{s}")
        w = Weights(w.n + 1, w.total + s)
        yield {"id": f"step{w.n}", "loss": 1 / w.n}  # a metric row
        yield w  # a checkpoint
    return w.total


def test_prepare_then_train_then_finetune_on_unread_rows(p, tmp_path):
    log = str(tmp_path / "log")
    data = p.table("data", [{"id": f"r{i}", "x": i} for i in range(4)])
    data["feat"] = fg.op(prepare)(data.x)
    metrics = p.table("metrics", fg.op(train, resume="w")(data.feat, log))
    ok(p.run(data, metrics))
    assert p.get(metrics.result) == 60
    data.append([{"id": f"r{i}", "x": i} for i in range(4, 6)])
    ok(p.run(data, metrics))
    lines = open(log).read().split()
    assert lines[5:] == ["start:4", "read:40", "read:50"], "continues from its checkpoint on unread rows"
    assert p.get(metrics.result) == 150
    assert p.sql("SELECT count(*) AS n FROM metrics").to_pylist() == [{"n": 6}]


def shaky(x: int, log: str) -> int:
    note(log, f"v1:{x}")
    if x == 3:
        raise ValueError("bad sample 3")
    return 2 * x


def fixed(x: int, log: str) -> int:
    note(log, f"v2:{x}")
    return 2 * x


def fixed_logged(x: int, log: str) -> int:
    print(f"doubling {x}")
    note(log, f"v3:{x}")
    return 2 * x


def test_develop_and_debug_loop(p, tmp_path):
    log = str(tmp_path / "log")
    t = p.table("t", [{"id": f"r{i}", "x": i} for i in range(5)])
    t["y"] = fg.op(shaky, name="f", retries=1)(t.x, log)
    assert p.run(t.y).wait(60).status == "partial"
    errors = p.sql("SELECT _id, message FROM fg.errors WHERE op = 'f'").to_pylist()
    assert len(errors) == 1 and "bad sample 3" in errors[0]["message"], errors
    t["y"] = (op := fg.op(fixed, name="f"))(t.x, log)
    ok(p.run(t.y, keep=[op], refresh={op: p.view("bad", "SELECT _id FROM t WHERE x = 3")}))
    assert calls(log) == sorted([f"v1:{i}" for i in range(5)] + ["v2:3"]), "only the failed row runs"
    t["y"] = (op := fg.op(fixed_logged, name="f"))(t.x, log)
    ok(p.run(t.y, keep=[op]))
    assert len(calls(log)) == 6, "a log-only change recomputes nothing"
    assert p.get(t.y) == [0, 2, 4, 6, 8]
