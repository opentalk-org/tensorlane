"""The acceptance pipeline, examples/speech/pipeline.py, in test mode with its backends
replaced by CPU stand-ins (tests/speech_fakes.py): every RUNS entry, and what design §9
says each one recomputes."""

import collections
import importlib
import pathlib
import sys

import pytest

import fieldgraph as fg

SPEECH = pathlib.Path(__file__).resolve().parents[1] / "examples" / "speech"


class Speech:
    def __init__(self, tmp, monkeypatch):
        self.ec = tmp / "ec.txt"
        self.ec.touch()
        files = tmp / "files"
        files.mkdir()
        monkeypatch.setenv("FG_SPEECH_EC", str(self.ec))
        monkeypatch.setenv("FG_SPEECH_FILES", str(files))
        monkeypatch.chdir(SPEECH)
        monkeypatch.syspath_prepend(str(SPEECH))
        for name in ("pipeline", "settings"):
            sys.modules.pop(name, None)
        import library
        import speech_fakes

        for module, names in speech_fakes.PATCHES.items():
            mod = importlib.import_module(f"library.{module}")
            for n in names:
                monkeypatch.setattr(mod, n, getattr(speech_fakes, n))
        assert library
        store = str(tmp / "store")
        real_project = fg.project
        monkeypatch.setattr(fg, "project", lambda name, **kw: real_project(name, store=store))
        import settings

        self.settings = settings
        settings.CONFIG.update(
            queries=["long interviews"],
            g2p_steps=4,
            rl_steps=4,
            tts_steps=20,  # the finetune runs tts_steps // 10
            asr_steps=6,
            classifier_steps=4,
            max_hours_per_speaker=1.0,
        )
        self.pipeline = None
        self.load()

    def load(self):
        """(Re)define the pipeline from the current settings, as a new client process would."""
        if self.pipeline is None:
            self.pipeline = importlib.import_module("pipeline")
        else:
            self.pipeline = importlib.reload(self.pipeline)
        return self.pipeline

    def counts(self):
        c = collections.Counter()
        for line in self.ec.read_text().split("\n"):
            if line:
                name, n = line.rsplit(" ", 1)
                c[name] += int(n)
        return c

    def run(self, entry, *targets):
        before = self.counts()
        job = self.pipeline.p.run(*(targets or self.pipeline.RUNS[entry]())).wait(600)
        assert job.status == "succeeded", job._error
        after = self.counts()
        return job, {k: after[k] - before[k] for k in after if after[k] != before[k]}

    def sql(self, q, params=None):
        return self.pipeline.p.sql(q, params).to_pylist()


@pytest.fixture
def speech(tmp_path, monkeypatch):
    return Speech(tmp_path, monkeypatch)


def test_speech_pipeline_runs_entries_and_recomputes_only_what_section_9_says(speech):
    # all: every stage, streaming end to end
    _, ran = speech.run("all")
    for op in (
        "search",
        "youtube_audio",
        "hf_rows",
        "Diarizer",
        "Denoiser",
        "MOS",
        "Processor",
        "Phonemizer",
        "tts:call",
        "asr:call",
        "evaluate_tts",
        "evaluate_asr",
        "export_asr",
        "train_voice:call",
        "train_style:call",
        "train_supervised:call",
        "train_rl:call",
    ):
        assert ran.get(op, 0) > 0, (op, ran)
    for trainer in ("train_voice", "train_style", "train_supervised", "train_rl", "tts", "asr"):
        assert ran.get(f"{trainer}:rows", 0) > 0, (trainer, ran)
    recordings = speech.sql("SELECT count(*) AS n FROM recordings")[0]["n"]
    assert recordings == 4 + 9  # 2 channels x 2 videos from one query, 3 rows x 3 HF datasets
    assert speech.sql("SELECT count(*) AS n FROM tts_checkpoints WHERE eval IS NOT NULL")[0]["n"] > 0
    assert speech.sql("SELECT count(*) AS n FROM asr_checkpoints")[0]["n"] > 0

    # rerun unchanged: every key is a hit; only store=False ops (normalize) may run inside readers
    _, ran = speech.run("all")
    assert set(ran) <= {"normalize"}, ran

    # stage 2 alone reads the ingest tables unlisted: still what "all" trained on, so it hits
    _, ran = speech.run("classifiers")
    assert not {"train_voice:call", "train_style:call"} & set(ran), ran

    # a) new audio: only the new recordings are processed; training is a new call on all data
    speech.settings.CONFIG["queries"] = ["long interviews", "audiobooks"]
    speech.load()
    parts_before = speech.sql("SELECT count(*) AS n FROM parts")[0]["n"]
    _, ran = speech.run("new-audio")
    new_recordings = speech.sql("SELECT count(*) AS n FROM recordings")[0]["n"] - recordings
    assert new_recordings == 4
    assert ran["youtube_audio"] == 4
    assert ran["Diarizer"] == new_recordings
    new_parts = speech.sql("SELECT count(*) AS n FROM parts")[0]["n"] - parts_before
    assert ran["Denoiser"] == new_parts
    assert ran.get("tts:call", 0) == 1
    for op in (
        "train_voice:call",
        "train_style:call",
        "train_supervised:call",
        "train_rl:call",
        "asr:call",
        "hf_rows",
    ):
        assert op not in ran, (op, ran)

    # b) changed TTS config: only training runs, on committed data
    speech.settings.CONFIG["tts_learning_rate"] = 1e-3
    speech.load()
    _, ran = speech.run("train-tts")
    assert set(ran) == {"tts:call", "tts:rows"}, ran

    # evaluate committed checkpoints: only the eval op runs, for checkpoints without a cell
    _, ran = speech.run("eval-tts")
    assert set(ran) == {"evaluate_tts"}, ran
    _, ran = speech.run("eval-tts")
    assert ran == {}, ran

    # finetune on rows the last model never read: new audio first, then a second call
    trained = speech.sql("SELECT count(*) AS n FROM tts_train")[0]["n"]
    speech.settings.CONFIG["queries"] = ["long interviews", "audiobooks", "lectures"]
    speech.load()
    _, ran = speech.run("finetune-new")
    unseen = speech.sql("SELECT count(*) AS n FROM tts_new")[0]["n"]
    assert unseen == speech.sql("SELECT count(*) AS n FROM tts_train")[0]["n"] - trained
    assert ran.get("tts:call", 0) == 1, ran
    assert 0 < ran["tts:rows"] <= unseen, ran
