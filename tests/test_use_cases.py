"""docs/architecture.md section 8: each use case's program at toy scale, and its "Then the
user | recomputes" table, counted by a log of real calls (one line per computation)."""

import collections
import dataclasses
import pathlib
import sys
from collections.abc import Generator, Iterable, Iterator

import pytest

import fieldgraph as fg
from conftest import rows


@dataclasses.dataclass
class Checkpoint:
    model: str
    step: int = 0


@dataclasses.dataclass
class Metric:
    step: int
    name: str
    value: float


class Log:
    def __init__(self, path: pathlib.Path):
        self.path = path
        self.path.touch()

    def counts(self) -> collections.Counter:
        return collections.Counter(self.path.read_text().split())

    def since(self, before: collections.Counter) -> dict:
        now = self.counts()
        return {k: now[k] - before[k] for k in now if now[k] != before[k]}


def note(path: str, what: str) -> None:
    with open(path, "a") as f:
        f.write(what + "\n")


TRAIN = """
from collections.abc import Generator, Iterable

from test_use_cases import Checkpoint, Metric, note

LOG = {log!r}


def train(examples: Iterable[dict], initial: Checkpoint, steps: int) -> Generator[object, None, Checkpoint]:
    note(LOG, "train")
    step, seen = 0, []
    while step < steps:
        for row in examples:
            step += 1
            seen.append(str(row.get("frames") or row.get("features") or row["_id"] if "_id" in row else row))
            yield Metric(step, "loss", 1 / step)
            if step % 2 == 0:
                yield Checkpoint(f"{{initial.model}}+{{len(seen)}}", step)
            if step >= steps:
                break
    return Checkpoint(f"{{initial.model}}+{{len(seen)}}", step)
"""

DECODE = """
from test_use_cases import note

LOG = {log!r}


def decode_clip(video: list[str]) -> list[str]:
    note(LOG, "decode")
    return [v.upper(){suffix} for v in video]
"""


# ── 8.1 Train your own model on your own files ──────────────────────────────────


@pytest.mark.in_process("defines a gpu=1 worker; test mode places it, this machine has no GPU")
def test_8_1_own_model_on_own_files(p, module, tmp_path):
    log = Log(tmp_path / "log.txt")
    lib = module(TRAIN.format(log=str(log.path)) + DECODE.format(log=str(log.path), suffix=""))
    decode = fg.op(lib.decode_clip, batch=fg.Batch(max_items=16))  # [2]
    trainer = fg.op(lib.train, resume="initial")  # [3]
    p.worker("gpu", ops=[decode, trainer], gpu=1)  # [4]
    clips = p.table("clips", [{"id": f"c{i}", "video": f"v{i}", "label": "a"} for i in range(4)])  # [5]
    clips["frames"] = decode(clips.video)  # [6]
    run = trainer(clips, initial=Checkpoint("resnet18"), steps=8)  # [7]
    p.table("checkpoints", run.of(Checkpoint))  # [8]
    p.table("metrics", run.of(Metric))  # [9]

    def go(*targets):
        before = log.counts()
        job = p.run(*(targets or (clips.frames, run))).wait(60)  # [10]
        assert job.status == "succeeded", job._error
        return log.since(before)

    assert go() == {"decode": 1, "train": 1}
    assert (
        rows(p, "SELECT step, value FROM metrics WHERE name = 'loss' ORDER BY step")[0]["step"] == 1
    )  # [11]
    # reruns unchanged: nothing
    assert go() == {}
    # appends new files: decode for the new rows only; the trainer retrains (its input changed)
    clips.append([{"id": "c4", "video": "v4", "label": "b"}, {"id": "c5", "video": "v5", "label": "b"}])
    ran = go()
    assert ran == {"decode": 1, "train": 1}
    assert len(rows(p, "SELECT frames FROM clips WHERE frames IS NOT NULL")) == 6
    # sets steps=20_000 (here 10): only the trainer, as a new call; frames are hits
    run = trainer(clips, initial=Checkpoint("resnet18"), steps=10)
    p.table("checkpoints", run.of(Checkpoint))
    assert go(clips.frames, run) == {"train": 1}
    # edits decode_clip: frames for every row, then the trainer
    lib = module(TRAIN.format(log=str(log.path)) + DECODE.format(log=str(log.path), suffix=' + "!"'))
    decode = fg.op(lib.decode_clip, batch=fg.Batch(max_items=16), name="decode_clip_v2")
    clips["frames"] = decode(clips.video)
    trainer = fg.op(lib.train, resume="initial", name="train_v2")
    run = trainer(clips, initial=Checkpoint("resnet18"), steps=10)
    assert go(clips.frames, run) == {"decode": 1, "train": 1}
    assert {r["frames"] for r in rows(p, "SELECT frames FROM clips")} == {f"V{i}!" for i in range(6)}
    # runs p.run(run) alone: only the trainer, on committed frames; undecoded rows read NULL
    clips.append([{"id": "c6", "video": "v6", "label": "c"}])
    assert go(run) == {"train": 1}
    assert rows(p, "SELECT frames FROM clips WHERE _id = 'c6'") == [{"frames": None}]


# ── 8.2 Preprocessing for a dataset, then training on it ────────────────────────


def hf_rows(dataset: str, revision: str, split: str, log: str) -> Iterator[dict]:
    note(log, "hf")
    for i in range(6):
        # the revision changes one row's audio; the others keep id and audio
        audio = f"{dataset}/{i}" + (f"@{revision}" if i == 0 else "")
        yield {"id": f"r{i}", "audio": audio, "text": f"text {i}", "speaker": f"s{i % 3}"}


def to_16k(audio: str, sample_rate: int, channels: int) -> str:
    return f"{audio}:{sample_rate}:{channels}"


def make_features(log: str):
    def features(audio: list[str], model: str) -> list[str]:
        note(log, f"features:{len(audio)}")
        return [f"feat({a})" for a in audio]

    return features


def make_split(log: str):
    def assign_split(group: str, seed: int, train_fraction: float, validation_fraction: float) -> str:
        note(log, "split")
        n = (sum(map(ord, group)) + seed) % 3
        return ["train", "validation", "test"][n]

    return assign_split


def make_evaluate(log: str, version: int = 1):
    def evaluate(ckpt: Checkpoint, examples: Iterable[dict]) -> float:
        note(log, "eval")
        return version * ckpt.step + len(list(examples)) / 100

    return evaluate


def make_train(log: str):
    def train(
        examples: Iterable[dict],
        validation: Iterable[dict],
        initial_checkpoint: Checkpoint,
        learning_rate: float,
        steps: int,
        seed: int,
    ) -> Generator[object, None, Checkpoint]:
        note(log, "train")
        step = initial_checkpoint.step
        while step < steps:
            n = 0
            for _ in examples:
                n += 1
                step += 1
                yield Metric(step, "loss", learning_rate / step)
                if step % 2 == 0:
                    yield Checkpoint(f"{initial_checkpoint.model}@{learning_rate}", step)
                if step >= steps:
                    break
            if n == 0:
                break
        return Checkpoint(f"{initial_checkpoint.model}@{learning_rate}", step)

    return train


def prepare_project(p, log, revision, seed, learning_rate, evaluate_version=1):
    hf = fg.op(hf_rows, name="hf_rows")
    to16 = fg.op(to_16k, store=False)
    feats = fg.op(make_features(log), name="features", batch=fg.Batch(max_items=64))
    split = fg.op(make_split(log), name="assign_split")
    train_asr = fg.op(
        make_train(log), name="train_asr", stream=["examples", "validation"], resume="initial_checkpoint"
    )
    evaluate = fg.op(
        make_evaluate(log, evaluate_version), name=f"evaluate_asr_v{evaluate_version}", stream=["examples"]
    )
    whisper = Checkpoint("whisper-small")

    @fg.graph
    def prepare(dataset, revision):
        raw = p.table("raw", hf(dataset=dataset, revision=revision, split="train", log=log))
        raw["features"] = feats(to16(raw.audio, sample_rate=16_000, channels=1), model=whisper.model)
        raw["split"] = split(raw.speaker, seed=seed, train_fraction=0.95, validation_fraction=0.03)
        return {
            s: p.view(
                f"asr_{s}",
                "SELECT _id, _id AS id, audio, text, features FROM raw WHERE split = :s AND length(text) > 0",
                params={"s": s},
            )
            for s in ("train", "validation", "test")
        }

    data = prepare("org/speech", revision)
    run = train_asr(
        data["train"],
        data["validation"],
        initial_checkpoint=whisper,
        learning_rate=learning_rate,
        steps=6,
        seed=0,
    )
    ckpts = p.table("asr_ckpts", run.of(Checkpoint))
    ckpts["eval"] = evaluate(ckpts, examples=data["test"])
    return data, run, ckpts


def test_8_2_prepare_a_dataset_then_train(p, tmp_path):
    log = Log(tmp_path / "log.txt")
    lp = str(log.path)

    def go(revision="a1b2c3", seed=1, lr=1e-4, evaluate_version=1, only_eval=False):
        data, run, ckpts = prepare_project(p, lp, revision, seed, lr, evaluate_version)
        before = log.counts()
        targets = (ckpts.eval,) if only_eval else (data["train"], run, ckpts.eval)
        job = p.run(*targets).wait(60)
        assert job.status == "succeeded", job._error
        ran = log.since(before)
        return {k.split(":")[0]: v for k, v in ran.items()}, ran

    ran, _ = go()
    assert {"hf", "features", "split", "train", "eval"} <= set(ran)
    # reruns unchanged: nothing
    assert go()[0] == {}
    # changes the revision: a new hf call; rows with the same id and audio keep features;
    # the trainer retrains
    ran, raw = go(revision="d4e5f6")
    assert ran["hf"] == 1 and ran["train"] == 1
    assert [k for k in raw if k.startswith("features")] == ["features:1"], raw
    # changes the split seed: split, views, the trainer and the eval; features are hits
    ran, _ = go(revision="d4e5f6", seed=2)
    assert "features" not in ran and {"split", "train", "eval"} <= set(ran) and "hf" not in ran
    # changes learning_rate: the trainer and the eval only
    ran, _ = go(revision="d4e5f6", seed=2, lr=1e-3)
    assert set(ran) == {"train", "eval"}, ran
    # fixes evaluate_asr, then p.run(ckpts.eval): the eval of every committed checkpoint
    committed = len(rows(p, "SELECT _id FROM asr_ckpts"))
    ran, _ = go(revision="d4e5f6", seed=2, lr=1e-3, evaluate_version=2, only_eval=True)
    assert ran == {"eval": committed}, ran


# ── 8.3 Train on data someone else prepared ─────────────────────────────────────


def test_8_3_train_on_data_someone_else_prepared(tmp_path):
    store = str(tmp_path / "store")
    log = Log(tmp_path / "log.txt")
    lp = str(log.path)
    team = fg.project("speech", store=store)
    parts = team.table(
        "parts", [{"id": f"p{i}", "clean_audio": f"a{i}", "mos": 4.5, "disagreement": 0.0} for i in range(4)]
    )
    job = team.run(parts).wait(60)
    assert job.status == "succeeded", job._error
    team_job = job.id

    me = fg.project("speech", store=store)  # [1]
    my_train = fg.op(
        make_train(lp), name="my_train", stream=["examples", "validation"], resume="initial_checkpoint"
    )  # [2]
    prosody = fg.op(lambda audio: f"pitch({audio})", name="prosody")  # [3]
    rows_view = me.view(
        "my_rows",
        f"""
        SELECT _id, clean_audio AS audio FROM parts FOR VERSION AS OF '{team_job}'
        WHERE mos >= 4 AND disagreement <= 0.1""",
    )  # [5]
    rows_view["pitch"] = prosody(rows_view.audio)  # [6]
    run = my_train(
        rows_view, rows_view, initial_checkpoint=Checkpoint("tiny"), learning_rate=1e-3, steps=4, seed=0
    )  # [7]
    me.table("my_ckpts", run.of(Checkpoint))  # [8]
    # [9] lists the view too: unlisted, it would be read as committed (rule 4), and it has no
    # committed version yet (architecture 8.3 lists only rows.pitch and run).
    job = me.run(rows_view, rows_view.pitch, run).wait(60)  # [9]
    assert job.status == "succeeded", job._error
    assert len(rows(me, "SELECT pitch FROM my_rows WHERE pitch IS NOT NULL")) == 4
    # the team adds data: with FOR VERSION AS OF, a rerun is all hits
    parts.append([{"id": "p9", "clean_audio": "a9", "mos": 5.0, "disagreement": 0.0}])
    team.run(parts).wait(60)
    before = log.counts()
    job = me.run(rows_view, rows_view.pitch, run).wait(60)
    assert job.status == "succeeded", job._error
    assert log.since(before) == {}
    assert len(rows(me, "SELECT * FROM my_rows")) == 4


# ── 8.4 Add data, finetune on what the last model never read ────────────────────


def test_8_4_finetune_on_rows_the_last_model_never_read(p, tmp_path):
    log = Log(tmp_path / "log.txt")
    lp = str(log.path)
    train_asr = fg.op(
        make_train(lp), name="train_asr", stream=["examples", "validation"], resume="initial_checkpoint"
    )
    asr_train = p.table("asr_train", [{"id": f"r{i}", "text": f"t{i}"} for i in range(4)])
    run = train_asr(
        asr_train, asr_train, initial_checkpoint=Checkpoint("whisper"), learning_rate=1e-4, steps=4, seed=0
    )
    p.table("asr_ckpts", run.of(Checkpoint))
    assert p.run(run).wait(60).status == "succeeded"
    asr_train.append([{"id": "r8", "text": "t8"}, {"id": "r9", "text": "t9"}])  # new raw rows arrived

    fresh = fg.op(dataclasses.replace)  # [1]
    last = p.sql("SELECT _call FROM asr_ckpts ORDER BY _pos DESC LIMIT 1").to_pylist()[0]["_call"]  # [2]
    new_rows = p.view(
        "asr_train_new",
        """
        SELECT * FROM asr_train
        WHERE _id NOT IN (SELECT _id FROM asr_train FOR VERSION AS OF :call)""",
        params={"call": last},
    )  # [3]
    start = fresh(run.result, step=0)
    tuned = train_asr(
        new_rows, asr_train, initial_checkpoint=start, learning_rate=1e-5, steps=2, seed=0
    )  # [4]
    p.table("asr_ckpts_tuned", tuned.of(Checkpoint))  # [5]
    before = log.counts()
    job = p.run(asr_train, new_rows, start, tuned).wait(60)  # [6]
    assert job.status == "succeeded", job._error
    assert log.since(before) == {"train": 1}, "the base is not retrained; one finetune call"
    assert sorted(r["_id"] for r in rows(p, "SELECT _id FROM asr_train_new")) == ["r8", "r9"]


# ── 8.5 Develop and debug a pipeline ────────────────────────────────────────────


def flaky_split(speaker: str) -> str:
    if speaker == "s1":
        raise ValueError("speaker s1 has no consent record")
    return "train"


def source(n: int, log: str) -> Iterator[dict]:
    for i in range(n):
        yield {"id": f"r{i:03d}", "speaker": f"s{i % 4}", "text": f"text {i}"}


def make_count(log: str):
    def count(text: str) -> int:
        note(log, "count")
        return len(text)

    return count


def test_8_5_develop_and_debug(p, tmp_path):
    log = Log(tmp_path / "log.txt")
    lp = str(log.path)
    raw = p.table("raw", fg.op(source)(n=40, log=lp))
    raw["split"] = fg.op(flaky_split, retries=1)(raw.speaker)
    raw["n"] = fg.op(make_count(lp), name="count")(raw.text)
    job = p.run(raw, raw.split, raw.n, limit=8).wait(60)  # [1]
    assert job.status == "succeeded", job._error
    errors = rows(p, "SELECT _id, error_type, message FROM fg.errors WHERE job = ?", [job.id])  # [2]
    assert {e["_id"] for e in errors} == {"r001", "r005"} and errors[0]["error_type"] == "ValueError"
    assert len(rows(p, "SELECT _id, text, split FROM raw LIMIT 20")) == 8  # [3]
    assert {r["op"] for r in job.progress().to_pylist()} >= {"count", "flaky_split"}  # [4]
    assert log.counts()["count"] == 8
    job = p.run(raw, raw.split, raw.n).wait(60)  # [5] the full run: the sample's rows are hits
    assert job.status == "succeeded", job._error
    assert log.counts()["count"] == 40


# ── The snippets of the docs, run as written ────────────────────────────────────

DOCS = pathlib.Path(__file__).resolve().parents[1] / "docs"

# The plain-Python libraries the snippets import, at toy scale.
FAKES = {
    "mylib/__init__.py": """
from collections.abc import Generator, Iterable
from dataclasses import dataclass
from pathlib import Path


@dataclass(frozen=True)
class Checkpoint:
    name: str
    step: int = 0


@dataclass(frozen=True)
class Metric:
    step: int
    name: str
    value: float


def prosody(audio: str) -> float:
    return float(len(audio))


def decode_clip(video: list[Path]) -> list[int]:
    return [len(Path(v).read_bytes()) for v in video]


def train(examples: Iterable[dict], initial: Checkpoint, steps: int) -> Generator[object, None, Checkpoint]:
    step = initial.step
    for _ in examples:
        step += 1
        yield Metric(step, "loss", 1 / step)
        yield Checkpoint(initial.name, step)
    return Checkpoint(initial.name, step)
""",
    "library/__init__.py": "",
    "library/types.py": """
from dataclasses import dataclass


@dataclass(frozen=True)
class Model:
    backend: str
    location: str
    revision: str | None = None


@dataclass(frozen=True)
class Checkpoint:
    model: Model
    state: str | None = None
    step: int = 0


@dataclass(frozen=True)
class Metric:
    step: int
    name: str
    value: float
""",
    "library/sources.py": """
from collections.abc import Iterator


def hf_rows(dataset: str, revision: str, split: str) -> Iterator[dict]:
    # Enough rows that each of the 8 trainer ranks gets some.
    for i in range(96):
        yield {"id": f"r{i}", "audio": f"{dataset}/{i}", "text": f"text {i}", "speaker": f"s{i % 3}"}
""",
    "library/audio.py": """
def normalize(audio: str, sample_rate: int, channels: int) -> str:
    return f"{audio}@{sample_rate}x{channels}"

""",
    "library/asr.py": """
from .types import Model


def features(audio: list[str], model: Model) -> list[str]:
    return [f"{model.location}:{a}" for a in audio]
""",
    "library/training.py": """
from collections.abc import Generator, Iterable

from .types import Checkpoint, Metric


def assign_split(group: str, seed: int, train_fraction: float, validation_fraction: float) -> str:
    return ("train", "validation", "test")[int(group[1:]) % 3]


def asr(examples: Iterable[dict], validation: Iterable[dict], initial_checkpoint: Checkpoint,
        learning_rate: float, steps: int, seed: int) -> Generator[object, None, Checkpoint]:
    step = initial_checkpoint.step
    for _ in examples:
        step += 1
        yield Metric(step, "loss", learning_rate / step)
        yield Checkpoint(initial_checkpoint.model, f"state{step}", step)
    return Checkpoint(initial_checkpoint.model, f"state{step}", step)


def evaluate_asr(model: dict, examples: Iterable[dict]) -> int:
    return sum(1 for _ in examples)
""",
}


def snippets(doc: pathlib.Path) -> list[tuple[str, str, bool]]:
    """(section number, code, runnable) of each ```python fence; `python illustrative`
    fences are sketches."""
    out, section, code, fence = [], "", None, ""
    for line in doc.read_text().splitlines():
        if code is None and line.startswith("#"):
            section = line.lstrip("#").split()[0]
        elif code is None and line.startswith("```python"):
            code, fence = [], line
        elif code is not None and line.startswith("```"):
            out.append((section, "\n".join(code), fence.strip() == "```python"))
            code = None
        elif code is not None:
            code.append(line)
    return out


def test_the_runnable_snippets_of_the_docs_run_as_written(tmp_path, monkeypatch):
    from fieldgraph.project import Project

    for path, src in FAKES.items():
        (tmp_path / "libs" / path).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / "libs" / path).write_text(src)
    monkeypatch.syspath_prepend(str(tmp_path / "libs"))
    for name in [m for m in sys.modules if m.split(".")[0] in ("mylib", "library")]:
        monkeypatch.delitem(sys.modules, name)
    monkeypatch.setenv("HOME", str(tmp_path))  # fg.project(name) stores under ~/.fieldgraph
    monkeypatch.chdir(tmp_path)
    for label in ("cat", "dog"):
        (tmp_path / "data" / label).mkdir(parents=True)
        (tmp_path / "data" / label / f"{label}1.mp4").write_bytes(label.encode())

    # A snippet's runs finish before the next snippet reads what they committed.
    run = Project.run

    def run_and_wait(self, *targets, **kw):
        job = run(self, *targets, **kw)
        assert job.wait(120).status == "succeeded", job._error
        return job

    monkeypatch.setattr(Project, "run", run_and_wait)

    def team_release(ns):
        team = fg.project("speech")
        parts = team.table(
            "parts",
            [
                {
                    "id": f"p{i}",
                    "clean_audio": f"a{i}",
                    "mos": 4.5,
                    "disagreement": 0.0,
                    "processed": {"transcript": f"t{i}"},
                }
                for i in range(4)
            ],
        )
        team.run(parts, name="release-1")

    # Sections whose program continues another's run in its namespace; others start fresh.
    continues = {"8.4": "8.2", "8.5": "8.2"}
    setup = {"8.3": team_release}
    ran, spaces = [], {}
    for doc in ("architecture.md", "design.md"):
        for section, code, runnable in snippets(DOCS / doc):
            if not runnable:
                continue
            ns = spaces.setdefault(continues.get(section, section), {})
            setup.get(section, lambda ns: None)(ns)
            exec(compile(code, f"{doc} {section}", "exec"), ns)
            ran.append(section)
    assert ran == ["8.1", "8.2", "8.3", "8.4", "8.5"]
