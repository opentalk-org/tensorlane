"""Scaled happy stories from docs/invariants.md, through the public API over fakes."""

import dataclasses
import os
import re
from collections.abc import Iterator
from pathlib import Path

import pytest
from conftest import run_script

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
    want = ["scrape:b"]
    for v in ("b0", "b1"):
        want += [f"download:yt/{v}", f"transcribe:{v}", f"cut:{v}", f"score:{v}:hello", f"score:{v}:world"]
    assert new == sorted(want), "only the new dataset's rows run"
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
    lines = (tmp_path / "log").read_text().split()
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


ROOT = Path(__file__).parent.parent
EXAMPLES, SKILL = sorted(ROOT.glob("examples/*.py")), sorted(ROOT.glob("skills/fieldgraph/**/*.md"))
DOCS = EXAMPLES + SKILL
OPEN = re.compile(r"^p = fg\.project\(.*\)$", re.MULTILINE)
# The project the skill's references assume: `clips` of files with a computed `text`, and
# `samples`, a table with a writer and the same column.
CLIPS = """
from pathlib import Path


def describe_text(path: Path) -> str:
    \"\"\"The number of characters in a file.\"\"\"
    return f"{len(path.read_text())} chars"


Path("main.txt").write_text("nine words")
clips = p.table("clips", [{"id": "c1", "audio": Path("main.txt")}])
clips["text"] = fg.op(describe_text)(clips.audio)
samples = p.table("samples", p.table("recordings", [{"id": "r1", "audio": Path("main.txt")}]))
samples["text"] = fg.op(describe_text)(samples.audio)
assert p.run(clips, samples).wait().status == "succeeded"
"""


def test_examples_and_skill_snippets_are_found():
    """A checkout without them fails, never passes by running nothing."""
    assert EXAMPLES, f"no examples/*.py under {ROOT}"
    assert ROOT / "skills/fieldgraph/SKILL.md" in SKILL, f"no skills/fieldgraph/SKILL.md under {ROOT}"
    snippets = [d for d in SKILL if re.search(r"```(python|sql)\n", d.read_text())]
    assert len(snippets) > 1, f"no python or sql snippets in the skill's references: {snippets}"


@pytest.mark.parametrize("doc", DOCS, ids=lambda d: str(d.relative_to(ROOT)))
def test_examples_and_skill_snippets_run_as_written(p, reopen, tmp_path, doc):
    opener = reopen.strip().splitlines()[-1]
    if doc.suffix == ".py":
        run_script(OPEN.sub(opener, doc.read_text()), tmp_path)
        return
    blocks = re.findall(r"```(python|sql)\n(.*?)```", doc.read_text(), re.DOTALL)
    assert blocks, f"{doc.name} has no python or sql block"
    run_script(reopen + CLIPS, tmp_path)
    for lang, code in blocks:
        jobs = [j["id"] for j in p.sql("SELECT id FROM fg.jobs ORDER BY submitted").to_pylist()]
        fill = {"<job>": jobs[-1], "<earlier_job>": jobs[0], "<op>": "describe_text", "<table>": "clips"}
        for k, v in {**fill, "<file>": "main.txt"}.items():
            code = code.replace(k, v)
        if lang == "sql":
            p.sql(code).to_pylist()
        else:
            run_script(OPEN.sub(opener, code), tmp_path)
