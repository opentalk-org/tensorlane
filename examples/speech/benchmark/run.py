"""Run caller-owned synthesis and scoring as typed Fieldgraph rows."""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import tempfile
import time
from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import cast

from .cases import CORPUS_PATH, cases
from .criteria import (
    BROKEN_MOS,
    BROKEN_SIMILARITY,
    BROKEN_WER,
    HARD_GATES,
    LABELS,
    POOL_SQL,
    AggregateVoice,
    BatchDecisions,
    BatchFeatures,
    CalibrationNode,
    LanguageCalibration,
    batch_consensus_contour,
    batch_repeat_similarity,
    own_reference_similarity,
    rank_voices,
)
from .failures import failure_graph
from .metrics import (
    acoustic_metrics,
    artifacts,
    pesq_score,
    transcript_metrics,
    vocalizations,
    voice_similarity,
)
from .models import MODELS, model_config, model_name
from .pipeline import batch_synthesis_node, reference_audio, synthesis_node
from .pronunciation import calibrate_pronunciation, score_pronunciation
from .scoring import GATES, GROUPS, METRICS, build_result
from .types import Adapter, BenchmarkResult, Evaluation, Review, Suite, Voice


def run_benchmark(
    checkpoints: str | Sequence[str],
    *,
    adapters: Mapping[str, Adapter] | None = None,
    voices: Sequence[Voice] | None = None,
    lang: str | None = None,
    suite: Suite = "full",
    repeats: int = 2,
    seed: int = 42,
    output_dir: str | Path | None = None,
    evaluation: Evaluation | None = None,
    categories: Sequence[str] | None = None,
    reviews: dict[str, Review] | None = None,
    built_in_recordings: str | Path | None = None,
) -> BenchmarkResult:
    """Benchmarks rows of the `mv_checkpoints` table, named by id. A row's `name` picks its
    adapter and its `blob` is the weights file the adapter loads. `lang` narrows the
    adapter's languages for these checkpoints. An adapter that clones speaks in every
    voice of `voices`, or in those whose ids it names; an adapter with built-in voices speaks in each of them too.
    `built_in_recordings` is the directory holding the recordings the built-in voices name."""
    import fieldgraph as fg

    checkpoints = [checkpoints] if isinstance(checkpoints, str) else list(checkpoints)
    if not checkpoints or len(set(checkpoints)) != len(checkpoints) or "references" in checkpoints:
        raise ValueError("Name distinct checkpoints; 'references' is not one")
    if repeats < 2:
        raise ValueError("At least two generations are required for consistency review")
    if lang not in (None, "pl", "en", "both"):
        raise ValueError("lang must be pl, en or both")
    if adapters is None:
        from examples.speech.models.adapters import ADAPTERS as adapters
    voices = list(voices) if voices is not None else [Voice()]
    if not voices or len({v.id for v in voices}) != len(voices):
        raise ValueError("Choose distinct, nonempty voice IDs")
    for voice in voices:
        if not voice.id or not voice.languages or set(voice.languages) - {"pl", "en"}:
            raise ValueError("Each voice needs an ID and supported languages")
    evaluation = evaluation or Evaluation()
    if set(evaluation.groups) - set(GROUPS) or len(set(evaluation.groups)) != len(evaluation.groups):
        raise ValueError("Choose distinct supported measurement groups")
    output = Path(output_dir or tempfile.mkdtemp(prefix="tts-benchmark-")).resolve()
    output.mkdir(parents=True, exist_ok=True)
    started = time.monotonic()
    p = (
        fg.project("tts-benchmark", cluster=evaluation.cluster)
        if evaluation.cluster
        else fg.project("tts-benchmark", store=str(output / "store"))
    )
    marks = ",".join("?" * len(checkpoints))
    records = {
        r["_id"]: r
        for r in p.sql(
            f"SELECT _id,name,blob FROM mv_checkpoints WHERE _id IN ({marks})", checkpoints
        ).to_pylist()
    }
    unknown = [entry for entry in checkpoints if entry not in records]
    if unknown:
        raise ValueError(f"No rows of mv_checkpoints with ids {unknown}")
    unadapted = sorted({r["name"] for r in records.values()} - set(adapters))
    if unadapted:
        raise ValueError(f"No adapters for checkpoints named {unadapted}")
    speaker_rows = _speaker_rows(voices)
    adapted = sorted({r["name"] for r in records.values()})
    # Every adapter's voices, not only this run's: the table `voices` is the whole set.
    built_in = [
        voice
        for name in sorted(adapters)
        for voice in _built_in_voices(name, adapters[name], built_in_recordings)
    ]
    _stored_parameters_kept(p, [*speaker_rows, *built_in])
    corpus = cases(suite, "both")
    if categories is not None:
        if not categories or set(categories) - {c["category"] for c in corpus}:
            raise ValueError("Unknown or empty case categories")
        corpus = [c for c in corpus if c["category"] in categories]
    chosen = {}
    for entry in checkpoints:
        adapter = adapters[records[entry]["name"]]
        languages = adapter.languages if lang in (None, "both") else (lang,)
        spoken = {*_cloned_languages(adapter, speaker_rows), *getattr(adapter, "voices", {})}
        chosen[entry] = [language for language in languages if language in spoken]
        if not any(c["language"] in chosen[entry] for c in corpus):
            raise ValueError("No cases match the configured voice languages")
    config = asdict(evaluation)
    config.pop("groups")
    config.pop("cluster")
    config["artifact_hashes"] = {}
    for field in ("utmos_checkpoint", "espeak_library"):
        path = config.get(field)
        if path and Path(path).is_file():
            with Path(path).open("rb") as source:
                config["artifact_hashes"][field] = hashlib.file_digest(source, "sha256").hexdigest()
    full_scoring = {"acoustic", "asr", "voice", "utmos", "events", "artifacts"} <= set(evaluation.groups)
    referenced = full_scoring and any(v["references"] for v in speaker_rows)
    nodes = _nodes(config, evaluation.groups, full_scoring)
    _benchmarked(p, chosen)
    p.table(
        "adapters",
        [
            dict(id=name, clones=bool(_clones(adapter)), cloned=_cloned(adapter))
            for name, adapter in adapters.items()
        ],
        doc="The adapters, whether each clones reference voices, and which ones when it names them.",
    )
    _requests(p, corpus, speaker_rows, built_in, repeats, seed)
    if referenced:
        _references(p, evaluation.seed)
    synthesis = {}
    for name in adapted:
        clips, synthesis[name] = _takes(p, name, adapters[name])
    nodes.measure(clips)
    targets = [clips, *(_decision_graph(p) if referenced else [])]
    # The failure detectors need the listeners' votes (`ratings.py`) to calibrate on.
    rated = referenced and bool(
        p.sql("SELECT 1 FROM fg.tables WHERE name = 'ratings' AND rows > 0").to_pylist()
    )
    detectors, detector_logic = {}, []
    if rated:
        detectors, detector_logic, failure_targets = failure_graph(p, clips, config)
        targets += failure_targets
    if evaluation.cluster:
        # UTMOS takes seconds per take; alone in its process it does not hold up the other models.
        models = dict(nodes.models)
        mos = models.pop("utmos", None)
        own = {name: op for name, op in synthesis.items() if adapters[name].env}
        # A take costs about a second of UTMOS and half a second of the other models, one take at a time
        # in a process: three processes of UTMOS keep up with one of the others, and leave the GPU memory to the generators.
        mos_processes, model_processes = (1 if mos is not None else 0), 1
        detector_processes = 1 if detectors else 0
        processes = (
            model_processes
            + sum(adapters[name].processes for name in own)
            + mos_processes
            + detector_processes
        )
        gpu_share = 1 / processes if evaluation.device == "cuda" else 0
        p.worker(
            "models",
            ops=[*models.values(), *(op for name, op in synthesis.items() if name not in own)],
            env=evaluation.worker_env,
            gpu=gpu_share,
            cpu=evaluation.threads,
            memory="16GB",
            count=model_processes,
        )
        if mos is not None:
            p.worker(
                "mos",
                ops=[mos],
                env=evaluation.worker_env,
                gpu=gpu_share,
                cpu=evaluation.threads,
                memory="8GB",
                count=mos_processes,
            )
        for name, op in own.items():
            p.worker(
                "generation_" + re.sub(r"\W", "_", name),
                ops=[op],
                env=adapters[name].env,
                gpu=gpu_share,
                cpu=evaluation.threads,
                memory="12GB",
                count=adapters[name].processes,
            )
        if detectors:
            p.worker(
                "detectors",
                ops=list(detectors.values()),
                env=str(Path(evaluation.worker_env).parent / "detector_env")
                if evaluation.worker_env
                else None,
                gpu=gpu_share,
                cpu=evaluation.threads,
                memory="12GB",
            )
        analysis_ops = [
            *nodes.logic,
            *detector_logic,
            *(
                [
                    "reference_audio",
                    "calibrate_reference",
                    "calibrate_language",
                    "calibrate_pronunciation",
                    "repeat_identity",
                    "consensus_contour",
                    "own_reference_similarity",
                    "criteria",
                    "aggregate_voice",
                ]
                if referenced
                else []
            ),
        ]
        if analysis_ops:
            # The scoring logic is pure Python, one core per process (about 550 MB each): one process
            # held a whole run's detectors to about 15 takes/s.
            p.worker(
                "analysis",
                ops=analysis_ops,
                env=evaluation.worker_env,
                cpu=1,
                memory="2GB",
                count=ANALYSIS_PROCESSES,
            )
    # One run after a scoring model's code is made faster: BENCHMARK_KEEP names the models whose stored
    # results the new code keeps (`keep=`); later runs need nothing.
    kept = [
        op for name, op in nodes.models.items() if name in os.environ.get("BENCHMARK_KEEP", "").split(",")
    ]
    job = p.run(*targets, keep=kept).wait()
    if job.status != "succeeded":
        errors = p.sql("SELECT op,message FROM fg.errors WHERE job = ? LIMIT 3", [job.id]).to_pylist()
        raise RuntimeError(f"Fieldgraph job {job.id}: {job.status}: {job._error}: {errors}")
    calibrations, reference_metrics = _reference_results(p, evaluation) if referenced else ({}, {})
    stored = p.sql(f"SELECT * FROM clips WHERE model IN ({marks})", checkpoints).to_pylist()
    order = {
        name: {value: i for i, value in enumerate(values)}
        for name, values in dict(
            model=checkpoints,
            case_id=[c["case_id"] for c in corpus],
            speaker=[v["id"] for v in (*speaker_rows, *built_in)],
        ).items()
    }
    stored.sort(key=lambda r: (*(order[name][r[name]] for name in order), r["repeat"]))
    for row in stored:
        row["generated"] = row.pop("value")
    missing = [
        row["_id"]
        for row in stored
        if row.get("generated") is None or any(row.get(group) is None for group in evaluation.groups)
    ]
    if missing:
        errors = p.sql("SELECT op,message FROM fg.errors WHERE job = ? LIMIT 3", [job.id]).to_pylist()
        raise RuntimeError(f"Fieldgraph job {job.id} left {len(missing)} sample rows incomplete: {errors}")
    if full_scoring and calibrations:
        decided = p.sql(
            f"SELECT _id,criteria FROM decisions WHERE model IN ({marks})", list(checkpoints)
        ).to_pylist()
        by_id = {r["_id"]: r["criteria"] for r in decided}
        if any(by_id.get(row["_id"]) is None for row in stored):
            raise RuntimeError(f"Fieldgraph job {job.id} left criterion decisions incomplete")
        for item in stored:
            item["criteria"] = {r["name"]: r for r in by_id[item["_id"]]}
        own = {
            r["_id"]: r
            for r in p.sql(
                "SELECT _id,reference_take,similarity FROM own_references "
                f"WHERE reference_take IS NOT NULL AND model IN ({marks})",
                list(checkpoints),
            ).to_pylist()
        }
        own_references = {r["reference_take"] for r in own.values()}
        for item in stored:
            if item["_id"] in own:
                item["own_reference"] = own[item["_id"]]["reference_take"]
                item["own_similarity"] = own[item["_id"]]["similarity"]
            elif item["id"] in own_references:
                item["own_reference"] = item["id"]
    audio = output / "audio"
    audio.mkdir(exist_ok=True)
    samples = []
    reviews = reviews or {}
    for item in stored:
        generated = item["generated"]
        metrics = dict.fromkeys(METRICS)
        metrics.update(
            {k: generated[k] for k in ("duration_s", "clipping_ratio", "energy_mean_dbfs", "energy_std_dbfs")}
        )
        measurements = {}
        for group in evaluation.groups:
            score = item[group]
            values = {k: score[k] for k in METRICS if score.get(k) is not None}
            details = {
                k: v
                for k, v in score.items()
                if k not in METRICS
                and k
                not in ("status", "error", "word_errors", "char_errors", "reference_words", "reference_chars")
                and v is not None
            }
            counts = {
                k: score[k]
                for k in ("word_errors", "char_errors", "reference_words", "reference_chars")
                if score.get(k) is not None
            }
            if counts:
                details["errors"] = counts
            if score["error"]:
                details["error"] = score["error"]
            measurements[group] = dict(status=score["status"], metrics=values, details=details)
            metrics.update(values)
        if "asr" in evaluation.groups:
            metrics["phonemes_per_second"] = item["asr"].get("phonemes_per_second")
        if full_scoring:
            measurements["pronunciation"] = dict(
                status=item["pronunciation"]["status"], metrics={}, details=item["pronunciation"]
            )
        target = audio / (item["id"] + ".wav")
        shutil.copyfile(p.get(generated["audio"]), target)
        names = [
            "model",
            "case_id",
            "category",
            "language",
            "text",
            "spoken_text",
            "spoken_references",
            "text_length",
            "style",
            "expected_expression",
            "seed",
            "repeat",
            "mode",
            "reference_id",
            "length_target",
            "text_family",
        ]
        row = {k: item[k] for k in names if item.get(k) is not None}
        row.update(
            id=item["id"],
            speaker=item["speaker"],
            speaker_kind=item["speaker_kind"],
            audio=str(target),
            status=generated["status"],
            error=generated["error"],
            elapsed_s=generated["elapsed_s"],
            sample_rate=generated["sample_rate"],
            num_samples=generated["num_samples"],
            metrics=metrics,
            measurements=measurements,
            review=reviews.get(item["id"], dict.fromkeys(GATES)),
        )
        if "criteria" in item:
            row["criteria"] = item["criteria"]
        if "own_reference" in item:
            row["own_reference"] = item["own_reference"]
            metrics["voice_similarity"] = item.get("own_similarity")
        metrics["expressiveness"] = row["review"].get("expressiveness")
        if (item.get("parameters") or {}).get("task"):
            row["conditioning"] = item["parameters"]
        samples.append(row)
    result = build_result(samples, reviews)
    if full_scoring and calibrations:
        ranked = []
        by_model = {entry: [] for entry in checkpoints}
        for r in p.sql(
            f"SELECT model,summary FROM voice_results WHERE model IN ({marks})", checkpoints
        ).to_pylist():
            by_model[r["model"]].append(dict(r["summary"], model=r["model"]))
        for summaries in by_model.values():
            summaries.sort(
                key=lambda r: (
                    r["hard_failures"] > 0,
                    -r["pass_fraction"],
                    r["hard_failures"],
                    r["failed"],
                    r["voice"],
                )
            )
            for rank, summary in enumerate(summaries, 1):
                summary["rank"] = rank
            ranked += summaries
    else:
        ranked = rank_voices(samples)
    result.update(calibration=calibrations, reference_metrics=reference_metrics, voice_ranking=ranked)
    for entry, summary in result["models"].items():
        voices_ranked = [r for r in ranked if r.get("model", entry) == entry]
        summary["automatic_status"] = (
            "disqualified"
            if any(r["hard_failures"] for r in voices_ranked)
            else "pending"
            if not voices_ranked or any(r["pending"] for r in voices_ranked)
            else "pass"
        )
    result["run"] = dict(
        framework="fieldgraph",
        job_id=job.id,
        table="clips",
        **({"cluster": evaluation.cluster} if evaluation.cluster else {"store": str(output / "store")}),
        suite=suite,
        languages=sorted({language for languages in chosen.values() for language in languages}),
        models=list(checkpoints),
        model_specs={
            entry: dict(
                adapter=records[entry]["name"],
                revision=records[entry]["blob"] or adapters[records[entry]["name"]].revision,
            )
            for entry in checkpoints
        },
        speakers=[*speaker_rows, *built_in],
        repeats=repeats,
        seed=seed,
        samples=len(samples),
        elapsed_s=time.monotonic() - started,
        measurement_groups=[*evaluation.groups, *(["pronunciation"] if full_scoring else [])],
        evaluation=config,
        pronunciation_calibration={
            r["language"]: r["thresholds"]
            for r in p.sql("SELECT language,thresholds FROM pronunciation_calibration").to_pylist()
        }
        if full_scoring and calibrations
        else {},
        corpus=dict(
            version=json.loads(CORPUS_PATH.read_text())["version"],
            sha256=hashlib.sha256(CORPUS_PATH.read_bytes()).hexdigest(),
        ),
    )
    if full_scoring and calibrations:
        compared = p.sql(
            f"SELECT model,language,mode,{','.join(COMPARED)} FROM model_comparison "
            "ORDER BY model,language,mode"
        ).to_pylist()
        result["run"]["model_comparison"] = compared
        result["run"]["voice_comparison"] = p.sql(
            f"SELECT model,language,mode,speaker,speaker_name,{','.join(COMPARED)} FROM voice_comparison "
            "ORDER BY model,language,mode,speaker"
        ).to_pylist()
        result["run"]["model_pages"] = [
            dict(id=model, label=model, url=f"../{model}/")
            for model in sorted({r["model"] for r in compared})
        ]
    length = [r for r in samples if "length_target" in r]
    if length:
        result["run"]["length_design"] = dict(
            targets=sorted({r["length_target"] for r in length}),
            tolerance_chars=10,
            families=sorted({r["text_family"] for r in length}),
        )
    temporary = output / ".results.json.tmp"
    temporary.write_text(json.dumps(result, ensure_ascii=False, allow_nan=False, indent=2))
    temporary.replace(output / "results.json")
    return cast(BenchmarkResult, result)


def _speaker_rows(voices):
    speaker_rows = []
    for voice in voices:
        row = asdict(voice)
        row["name"] = voice.name or voice.id
        row["reference_audio"] = str(voice.reference_audio) if voice.reference_audio else None
        if voice.reference_audio:
            with Path(voice.reference_audio).open("rb") as source:
                row["reference_sha256"] = hashlib.file_digest(source, "sha256").hexdigest()
        references = []
        for ref in voice.references:
            path = Path(ref.audio)
            with path.open("rb") as source:
                digest = hashlib.file_digest(source, "sha256").hexdigest()
            if not ref.id or not ref.text.strip():
                raise ValueError("References need an ID and transcript")
            references.append(dict(id=ref.id, audio=str(path.resolve()), text=ref.text, sha256=digest))
        if references and (
            len({r["sha256"] for r in references}) != len(references)
            or len({r["id"] for r in references}) != len(references)
        ):
            raise ValueError("Reference clips and IDs must be distinct")
        row["references"] = references
        for pair in row["paired_audio"].values():
            with Path(pair["path"]).open("rb") as source:
                pair["sha256"] = hashlib.file_digest(source, "sha256").hexdigest()
        row["languages"] = list(voice.languages)
        speaker_rows.append(row)
    return speaker_rows


def _clones(adapter):
    return getattr(adapter, "clones", True)


def _cloned(adapter):
    """The reference voices an adapter names to clone, or None for all of them."""
    clones = _clones(adapter)
    return sorted(clones) if isinstance(clones, frozenset) else None


def _cloned_languages(adapter, speaker_rows):
    named = _cloned(adapter)
    return {
        language
        for v in speaker_rows
        if _clones(adapter) and (named is None or v["id"] in named)
        for language in v["languages"]
    }


def _built_in_voices(name, adapter, recordings=None):
    """The built-in voices of an adapter as speakers: `<adapter>:<voice>`. One that names
    a recording has that file of the directory `recordings` as its reference."""
    declared, languages = {}, {}
    for language, voices in getattr(adapter, "voices", {}).items():
        for voice in voices:
            if isinstance(voice, str):
                voice = dict(name=voice, parameters=None, recording=None, text=None)
            else:
                voice = asdict(voice)
            if declared.setdefault(voice["name"], voice) != voice:
                raise ValueError(f"{name}:{voice['name']} is declared differently per language")
            languages.setdefault(voice["name"], []).append(language)
    rows = []
    for voice, spoken in languages.items():
        row = dict(
            id=f"{name}:{voice}",
            name=voice,
            languages=spoken,
            kind="ordinary",
            adapter=name,
            parameters=dict(declared[voice].get("parameters") or dict(voice=voice)),
            references=[],
        )
        recording = declared[voice].get("recording")
        if recording:
            if recordings is None:
                raise ValueError(f"{name}:{voice} names the recording {recording}: pass built_in_recordings")
            path = Path(recordings).resolve() / recording
            if not path.is_file():
                raise ValueError(f"{name}:{voice}: no recording {path}")
            with path.open("rb") as source:
                digest = hashlib.file_digest(source, "sha256").hexdigest()
            row.update(
                reference_audio=str(path), reference_text=declared[voice]["text"], reference_sha256=digest
            )
        rows.append(row)
    return rows


def _stored_parameters_kept(p, voices):
    """Fails when the voices' parameter keys are not those of the stored table `voices`.
    `parameters` is one struct column: a key that comes or goes changes it in every row
    that has parameters, and with it the inputs of those voices' stored takes."""
    declared = {key for voice in voices for key in voice["parameters"]}
    if not declared or not p.sql("SELECT 1 FROM fg.tables WHERE name = 'voices' AND rows > 0").to_pylist():
        return
    rows = p.sql("SELECT parameters FROM voices WHERE parameters IS NOT NULL LIMIT 1").to_pylist()
    stored = set(rows[0]["parameters"]) if rows else declared
    if declared != stored:
        raise ValueError(
            f"The voices' parameters {sorted(declared)} are not the stored ones, {sorted(stored)}: "
            "every stored take of a voice with parameters would be generated again"
        )


def _reference_results(p, evaluation):
    columns = ["reference_sha256 AS sha256", "speaker", "value AS generated", "features", *evaluation.groups]
    reference_stored = p.sql(
        f"SELECT _id,{','.join(columns)} FROM clips WHERE model = 'references' ORDER BY _pos"
    ).to_pylist()
    missing = [r["_id"] for r in reference_stored if any(r.get(group) is None for group in evaluation.groups)]
    if missing:
        raise RuntimeError(f"Reference scoring left {len(missing)} rows incomplete")
    reference_metrics = {}
    for r in reference_stored:
        metrics = {
            k: v
            for group in evaluation.groups
            for k, v in r[group].items()
            if v is not None and (k in METRICS or k == "phoneme_count")
        }
        metrics["clipping_ratio"] = r["generated"]["clipping_ratio"]
        metrics["phonemes_per_second"] = r["asr"].get("phonemes_per_second")
        reference_metrics[r["sha256"]] = dict(
            speaker=r["speaker"],
            metrics=metrics,
            features=r["features"],
            asr_transcript=r["asr"].get("hypothesis"),
            asr_words=r["asr"].get("words") or [],
            asr_marks=r["asr"].get("word_marks"),
        )
    calibrations = {
        r["voice"]: r["thresholds"]
        for r in p.sql("SELECT voice,thresholds FROM voice_calibration").to_pylist()
    }
    return calibrations, reference_metrics


# What each node reads; a node not named here reads the audio, `clips.value`, alone.
INPUTS = {
    "phonemes": lambda t: (t.text, t.language, t.spoken_references),
    "speaker_embeddings": lambda t: (t.value, t.reference_audio),
    "utmos": lambda t: (t.value, t.seed),
    "acoustic": lambda t: (t.signal, t.phonemes),
    "asr": lambda t: (t.language, t.spoken_references, t.value, t.transcript, t.signal, t.phonemes),
    "voice": lambda t: (t.speaker_embeddings,),
    "pesq": lambda t: (t.text, t.case_id, t.paired_audio, t.value),
    "events": lambda t: (t.event_scores,),
    "artifacts": lambda t: (t.value, t.nisqa),
    "features": lambda t: (t.text, t.value, t.acoustic, t.asr),
    "pronunciation": lambda t: (t.text, t.value, t.asr, t.phoneme_posteriors, t.phonemes),
}


@dataclass
class Nodes:
    """The benchmark's ops, applied to the samples and to the reference recordings.
    `models` run a model or an external tool and return its output; `logic` computes the
    metrics from those outputs."""

    measure: Callable
    models: dict
    logic: list


def _nodes(config, groups, full):
    import fieldgraph as fg

    def model(name, **options):
        settings = model_config(name, config)
        return fg.op(MODELS[name], name=model_name(name, settings), init=dict(config=settings), **options)

    def logic(fn, name, items=32):
        return fg.op(fn, name=name, batch=fg.Batch(max_items=items))

    uses = {
        "phonemes": full or {"acoustic", "asr"} & set(groups),
        "signal": full or {"acoustic", "asr"} & set(groups),
        "transcript": "asr" in groups,
        "speaker_embeddings": "voice" in groups,
        "utmos": "utmos" in groups,
        "event_scores": "events" in groups,
        "nisqa": "artifacts" in groups,
        "phoneme_posteriors": full,
    }
    batches = {"phonemes": fg.Batch(max_items=64)}
    models = {
        name: model(name, batch=batches.get(name, fg.Batch(max_items=32, max_wait_ms=100)))
        for name, used in uses.items()
        if used
    }
    metrics = {
        "acoustic": logic(acoustic_metrics, "acoustic_metrics"),
        "asr": logic(transcript_metrics, "transcript_metrics"),
        "voice": logic(voice_similarity, "voice_similarity"),
        "pesq": logic(pesq_score, "pesq"),
        "events": logic(vocalizations, "vocalizations"),
        "artifacts": logic(artifacts, "artifacts"),
    }
    metrics = {name: op for name, op in metrics.items() if name in groups}
    if full:
        metrics["features"] = logic(BatchFeatures, "features")
        metrics["pronunciation"] = logic(score_pronunciation, "pronunciation", 8)

    def measure(t):
        for name, op in {**models, **metrics}.items():
            t[name] = op(*INPUTS.get(name, lambda t: (t.value,))(t))

    return Nodes(measure, models, list(metrics.values()))


def _benchmarked(p, chosen):
    """Names the checkpoints to benchmark, each with its languages, in the table `models`.
    The checkpoints other runs named stay."""
    models = p.table("models", doc="The rows of mv_checkpoints to benchmark, and the languages of each.")
    stored = set()
    if p.sql("SELECT 1 FROM fg.tables WHERE name = 'models' AND rows > 0").to_pylist():
        stored = {r["_id"] for r in p.sql("SELECT _id FROM models").to_pylist()}
    for entry, languages in chosen.items():
        if entry in stored:
            models.update(entry, languages=languages)
        else:
            models.append([dict(id=entry, languages=languages)])


CASE_COLUMNS = (
    "case_id",
    "language",
    "category",
    "text",
    "spoken_text",
    "style",
    "expected_expression",
    "text_length",
    "length_target",
    "text_family",
)


def _requests(p, corpus, speaker_rows, built_in, repeats, seed):
    """The view `requests`: one row per take, for every benchmarked checkpoint, each case
    in its languages, each voice that speaks the case's language, and each repeat. A
    checkpoint whose adapter clones speaks in every reference voice, or in those it names (`mode` 'clone'); a
    built-in voice is spoken by the checkpoints of its adapter (`mode` 'built-in'), from
    its recording when it has one."""
    p.table(
        "cases",
        [dict(id=c["case_id"], **{name: c.get(name) for name in CASE_COLUMNS}) for c in corpus],
        doc="The texts every model speaks.",
    )
    recordings = []
    for voice in speaker_rows:
        references = voice["references"] or [
            dict(
                id="reference",
                audio=voice["reference_audio"],
                text=voice["reference_text"],
                sha256=voice.get("reference_sha256"),
            )
        ]
        for place, reference in enumerate(references):
            recordings.append(
                dict(
                    id=voice["id"] + ":" + reference["id"],
                    speaker=voice["id"],
                    speaker_name=voice["name"],
                    speaker_kind=voice["kind"],
                    languages=voice["languages"],
                    reference_id=reference["id"],
                    place=place,
                    calibration=bool(voice["references"]),
                    audio=Path(reference["audio"]) if reference["audio"] else None,
                    text=reference["text"],
                    sha256=reference["sha256"],
                    parameters=voice["parameters"] or None,
                    paired_audio=voice["paired_audio"] or None,
                    adapter=None,
                )
            )
    for voice in built_in:
        recordings.append(
            dict(
                id=voice["id"],
                speaker=voice["id"],
                speaker_name=voice["name"],
                speaker_kind=voice["kind"],
                languages=voice["languages"],
                reference_id=None,
                place=0,
                calibration=False,
                audio=Path(voice["reference_audio"]) if "reference_audio" in voice else None,
                text=voice.get("reference_text"),
                sha256=voice.get("reference_sha256"),
                parameters=voice["parameters"],
                paired_audio=None,
                adapter=voice["adapter"],
            )
        )
    p.table(
        "voices",
        recordings,
        doc="The voices' reference recordings; a voice is cloned from its first. "
        "A row with an `adapter` is a built-in voice of that adapter's model, "
        "with the recording its authors ship or without one.",
    )
    take = "concat(m._id,'+',c.case_id,'+',v.speaker,'+',CAST(r.repeat AS STRING))"
    p.view(
        "requests",
        f"""
        SELECT {take} AS _id,{take} AS id,m._id AS model,k.name AS adapter,k.blob AS weights,
               {",".join("c." + name for name in CASE_COLUMNS)},make_array(c.spoken_text) AS spoken_references,
               v.speaker,v.speaker_name,v.speaker_kind,v.languages,v.reference_id,v.audio AS reference_audio,
               v.text AS reference_text,v.sha256 AS reference_sha256,v.parameters,v.paired_audio,
               r.repeat,:seed + r.repeat AS seed,
               CASE WHEN v.adapter IS NULL THEN 'clone' ELSE 'built-in' END AS mode
        FROM models m JOIN mv_checkpoints k ON m._id=k._id
        JOIN adapters a ON a._id=k.name
        JOIN cases c ON array_has(m.languages,c.language)
        JOIN voices v ON array_has(v.languages,c.language) AND v.place=0
             AND CASE WHEN v.adapter IS NULL THEN a.clones AND (a.cloned IS NULL OR array_has(a.cloned,v.speaker))
                      ELSE v.adapter=k.name END
        CROSS JOIN (SELECT unnest(range(0,:repeats)) AS repeat) r
        """,
        params=dict(seed=seed, repeats=repeats),
        store=False,
        doc="One take to make: a benchmarked checkpoint, a text, a voice and a seed.",
    )


def _references(p, seed):
    """The reference recordings as rows of `clips`: their audio is the recording itself."""
    import fieldgraph as fg

    recordings = p.view(
        "references",
        """
        SELECT _id,_id AS id,'references' AS model,speaker,text,languages[1] AS language,:seed AS seed,
               place AS repeat,concat('reference:',reference_id) AS case_id,reference_id,
               audio AS reference_audio,sha256 AS reference_sha256,make_array(text) AS spoken_references
        FROM voices WHERE calibration
        """,
        params=dict(seed=seed),
        store=False,
    )
    p.table(
        "clips",
        fg.op(reference_audio, name="reference_audio")(
            recordings.reference_audio, recordings.reference_sha256
        ),
    )


COMPARED = (
    "takes",
    "generated",
    "wer",
    "cer",
    "utmosv2",
    "voice_similarity",
    "phonemes_per_second",
    "score",
    "broken",
    "passed",
    "evaluated",
    *(f"{name}_{count}" for name in LABELS for count in ("failed", "judged")),
)


# A take's mode. A row of `clips` gets the column when its adapter next runs; one without
# it is a cloned take.
TAKE_MODE = "coalesce(s.mode,'clone')"
ANALYSIS_PROCESSES = 8
# The checks that apply to a take in either mode: a built-in voice has no calibrated
# reference to be the wrong speaker of.
SCORED = tuple(name for name in LABELS if name != "wrong_speaker")
# Every take; one of a built-in voice without a recording is paired with the take that
# voice has as its reference: the checkpoint's first take of the language's two-sentence
# text. The other takes, and that reference take, have no pair. The view holds every take
# because the op column of a view without rows does not exist for the comparison to read.
OWN_REFERENCES = f"""
    SELECT s._id,s.model,r.id AS reference_take,
           CASE WHEN r._id IS NOT NULL THEN s.voice.embedding END AS embedding,
           r.voice.embedding AS reference
    FROM clips s LEFT JOIN clips r ON r.model=s.model AND r.speaker=s.speaker AND r.repeat=0
         AND r.case_id=concat(s.language,':two_sentences:neutral') AND r._id<>s._id
         AND {TAKE_MODE}='built-in' AND s.reference_sha256 IS NULL
    WHERE s.model <> 'references'
"""


def _comparison_sql(by):
    """The comparison per model, language and mode, and per each column of `clips` in
    `by`: the takes generated, the mean measurements, the checks passed, and per check the
    takes it failed out of those it judged. `voice_similarity` is a take's similarity to
    its reference recording, or to its voice's own reference take. `broken` counts the
    broken takes (`criteria.BROKEN_SIMILARITY`). `score` is the mean over the takes of
    each take's score: 0 for a broken take, else the share of the `SCORED` checks that
    judged it that it passes. A take whose generation failed counts 1.0 in WER and CER,
    and every applicable check as not passed."""
    group = {column: "s." + column for column in ("model", "language", "mode", *by)}
    group["mode"] = TAKE_MODE
    similarity = "coalesce(CAST(s.voice.voice_similarity AS DOUBLE),o.similarity)"
    broken = (
        f"(s.value.status<>'ok' OR d.not_stopping_failed=1 OR {similarity}<{BROKEN_SIMILARITY} "
        f"OR CAST(s.asr.wer AS DOUBLE)>{BROKEN_WER} OR CAST(s.utmos.utmosv2 AS DOUBLE)<{BROKEN_MOS})"
    )
    scored = {count: "+".join(f"d.{name}_{count}" for name in SCORED) for count in ("failed", "judged")}
    checks = ",".join(
        f"max(CASE WHEN c.name='{name}' AND c.applicability<>'not_applicable' AND c.failed THEN 1 ELSE 0 END) AS {name}_failed,"
        f"max(CASE WHEN c.name='{name}' AND c.applicability<>'not_applicable' AND c.failed IS NOT NULL THEN 1 ELSE 0 END) AS {name}_judged"
        for name in LABELS
    )
    sums = ",".join(
        f"sum(d.{name}_{count}) AS {name}_{count}" for name in LABELS for count in ("failed", "judged")
    )
    return f"""
        SELECT concat_ws(':', {",".join(group.values())}) AS _id,
               {",".join(f"{value} AS {column}" for column, value in group.items())},
               {"max(s.speaker_name) AS speaker_name," if "speaker" in by else ""}
               count(*) AS takes,
               sum(CASE WHEN s.value.status='ok' THEN 1 ELSE 0 END) AS generated,
               avg(CASE WHEN s.value.status='ok' THEN least(CAST(s.asr.wer AS DOUBLE),1.0) ELSE 1.0 END) AS wer,
               avg(CASE WHEN s.value.status='ok' THEN least(CAST(s.asr.cer AS DOUBLE),1.0) ELSE 1.0 END) AS cer,
               avg(CAST(s.utmos.utmosv2 AS DOUBLE)) AS utmosv2,
               avg({similarity}) AS voice_similarity,
               avg(CAST(s.asr.phonemes_per_second AS DOUBLE)) AS phonemes_per_second,
               avg(CASE WHEN {broken} THEN 0.0
                        ELSE 1-CAST({scored["failed"]} AS DOUBLE)/nullif({scored["judged"]},0) END) AS score,
               sum(CASE WHEN {broken} THEN 1 ELSE 0 END) AS broken,
               sum(d.passed) AS passed,
               sum(CASE WHEN s.value.status='ok' THEN d.evaluated ELSE d.applicable END) AS evaluated,
               {sums}
        FROM clips s JOIN (
            SELECT _id,
                   sum(CASE WHEN c.applicability<>'not_applicable' AND c.failed=false THEN 1 ELSE 0 END) AS passed,
                   sum(CASE WHEN c.applicability<>'not_applicable' AND c.failed IS NOT NULL THEN 1 ELSE 0 END) AS evaluated,
                   sum(CASE WHEN c.applicability<>'not_applicable' THEN 1 ELSE 0 END) AS applicable,
                   {checks}
            FROM (SELECT _id,unnest(CAST(criteria AS ARRAY<STRUCT<name STRING, value DOUBLE, lower DOUBLE, upper DOUBLE, failed BOOLEAN, measure STRING, basis STRING, applicability STRING>>)) AS c FROM decisions)
            GROUP BY _id
        ) d ON s._id=d._id
        LEFT JOIN own_references o ON s._id=o._id
        GROUP BY {",".join(group.values())}
    """


def _takes(p, name, adapter):
    """The takes of every checkpoint named `name` as rows of `clips`: their requests, with
    the audio the adapter's synthesis op makes as `value`."""
    import fieldgraph as fg

    slug = re.sub(r"\W", "_", name)
    rows = p.view(
        f"{slug}_requests",
        "SELECT * FROM requests WHERE adapter = :name",
        params=dict(name=name),
        store=False,
    )
    batched = hasattr(adapter.synthesize, "batch")
    node = (batch_synthesis_node if batched else synthesis_node)(adapter.spec, adapter.synthesize)
    op = fg.op(
        node,
        name=f"synthesize_{slug}",
        **(
            dict(batch=fg.Batch(max_items=16, max_cost=8000, cost="text_length", max_wait_ms=100))
            if batched
            else {}
        ),
    )
    audio = op(
        rows.text,
        rows.language,
        rows.seed,
        rows.case_id,
        rows.style,
        rows.speaker,
        rows.speaker_name,
        rows.speaker_kind,
        rows.languages,
        rows.reference_audio,
        rows.reference_text,
        rows.reference_sha256,
        rows.parameters,
        rows.paired_audio,
        rows.weights,
    )
    clips = p.table(
        "clips", audio, doc="Every checkpoint's takes and the reference recordings, with their scores."
    )
    return clips, op


def _decision_graph(p):
    """Calibration from the reference recordings, then decisions and summaries per model.
    Every view reads `clips`: the references by `model = 'references'`, each model's
    takes by its name."""
    import fieldgraph as fg

    names = dict(voice="identity", value="generated")
    groups = ",".join(
        f"array_agg({column} ORDER BY repeat,id) AS " + names.get(column, column)
        for column in ["acoustic", "asr", "voice", "utmos", "value", "features", "events", "artifacts"]
    )
    controls = p.view(
        "voice_calibration",
        f"SELECT speaker AS _id,speaker AS voice,{groups} FROM clips WHERE model = 'references' GROUP BY speaker",
    )
    controls["thresholds"] = fg.op(CalibrationNode, name="calibrate_reference")(
        controls.voice,
        controls.acoustic,
        controls.asr,
        controls.identity,
        controls.utmos,
        controls.generated,
        controls.features,
        controls.events,
        controls.artifacts,
    )
    languages = p.view(
        "language_calibration",
        f"SELECT language AS _id,language,{groups} FROM clips WHERE model = 'references' GROUP BY language",
        doc="The baseline of a voice without reference recordings: every recording of its language.",
    )
    languages["thresholds"] = fg.op(LanguageCalibration, name="calibrate_language")(
        languages.language,
        languages.acoustic,
        languages.asr,
        languages.identity,
        languages.utmos,
        languages.generated,
        languages.features,
        languages.events,
        languages.artifacts,
    )
    pronunciation_controls = p.view(
        "pronunciation_calibration",
        "SELECT language AS _id,language,array_agg(pronunciation ORDER BY id) AS scores FROM clips WHERE model = 'references' GROUP BY language",
    )
    pronunciation_controls["thresholds"] = fg.op(calibrate_pronunciation, name="calibrate_pronunciation")(
        pronunciation_controls.scores
    )
    repeats_table = p.view(
        "repeats",
        "SELECT concat(model, ':', speaker, ':', case_id) AS _id, model, speaker, case_id, array_agg(voice.embedding ORDER BY _id) AS embeddings, array_agg(asr.phonemes_per_second ORDER BY _id) AS rates, array_agg(features.intonation_profile ORDER BY _id) AS profiles, array_agg(features.word_durations ORDER BY _id) AS durations FROM clips WHERE model <> 'references' GROUP BY model,speaker,case_id",
    )
    repeats_table["consistency"] = fg.op(
        batch_repeat_similarity, name="repeat_identity", batch=fg.Batch(max_items=32)
    )(repeats_table.embeddings, repeats_table.rates, repeats_table.profiles, repeats_table.durations)
    contours = p.view(
        "contours",
        "SELECT concat(speaker, ':', case_id) AS _id, speaker, case_id, array_agg(model ORDER BY _id) AS models, array_agg(features.intonation_profile ORDER BY _id) AS profiles FROM clips "
        f"WHERE {POOL_SQL} GROUP BY speaker,case_id",
        doc="Per text and voice, the pitch contour of the pool's takes (`criteria.POOL_MODELS`) and the one they agree on.",
    )
    contours["consensus"] = fg.op(
        batch_consensus_contour, name="consensus_contour", batch=fg.Batch(max_items=32)
    )(contours.models, contours.profiles)
    own = p.view("own_references", OWN_REFERENCES)
    own["similarity"] = fg.op(
        own_reference_similarity, name="own_reference_similarity", batch=fg.Batch(max_items=32)
    )(own.embedding, own.reference)
    decisions = p.view(
        "decisions",
        f"""
        SELECT s._id,s.model,s.text,s.value AS generated,s.features,s.acoustic,s.asr,s.voice,s.utmos,
               s.events,s.artifacts,s.pronunciation,{TAKE_MODE} AS mode,pc.thresholds AS pronunciation_calibration,
               c.thresholds AS calibration,l.thresholds AS language_calibration,
               r.consistency AS repeat_similarity,k.consensus
        FROM clips s LEFT JOIN voice_calibration c ON s.speaker=c.voice
        JOIN language_calibration l ON s.language=l.language
        JOIN repeats r ON s.model=r.model AND s.speaker=r.speaker AND s.case_id=r.case_id
        JOIN pronunciation_calibration pc ON s.language=pc.language
        LEFT JOIN contours k ON s.speaker=k.speaker AND s.case_id=k.case_id
        WHERE s.model <> 'references'
        """,
    )
    decisions["criteria"] = fg.op(BatchDecisions, name="criteria", batch=fg.Batch(max_items=32))(
        decisions.text,
        decisions.generated,
        decisions.features,
        decisions.acoustic,
        decisions.asr,
        decisions.voice,
        decisions.utmos,
        decisions.calibration,
        decisions.repeat_similarity,
        decisions.events,
        decisions.artifacts,
        decisions.pronunciation,
        decisions.pronunciation_calibration,
        decisions.mode,
        decisions.language_calibration,
        decisions.consensus,
    )
    hard_names = ",".join("'" + name + "'" for name in sorted(HARD_GATES))
    aggregates = p.view(
        "voice_results",
        f"""
        SELECT concat(s.model, ':', s.speaker, ':', s.language) AS _id,s.model,s.speaker AS speaker,s.language,
               count(DISTINCT s._id) AS samples,
               sum(CASE WHEN d.criterion.applicability='applicable' AND d.criterion.failed=false THEN 1 ELSE 0 END) AS passed,
               sum(CASE WHEN d.criterion.applicability='applicable' AND d.criterion.failed=true THEN 1 ELSE 0 END) AS failed,
               sum(CASE WHEN d.criterion.applicability='applicable' AND d.criterion.failed IS NULL THEN 1 ELSE 0 END) AS pending,
               sum(CASE WHEN d.criterion.name IN ({hard_names}) AND d.criterion.failed=true THEN 1 ELSE 0 END) AS hard,
               avg(CASE WHEN d.criterion.name='skipped_words' AND d.criterion.applicability='applicable' THEN CAST(s.asr.wer AS DOUBLE) END) AS wer,avg(CASE WHEN d.criterion.name='skipped_words' AND d.criterion.applicability='applicable' THEN CAST(s.asr.cer AS DOUBLE) END) AS cer,avg(CASE WHEN d.criterion.name='wrong_speaker' THEN CAST(s.utmos.utmosv2 AS DOUBLE) END) AS utmos,
               avg(CASE WHEN d.criterion.name='wrong_speaker' THEN CAST(s.voice.voice_similarity AS DOUBLE) END) AS similarity,avg(CASE WHEN d.criterion.name='wrong_speaker' THEN CAST(s.asr.phonemes_per_second AS DOUBLE) END) AS rate
        FROM clips s JOIN (SELECT _id,unnest(CAST(criteria AS ARRAY<STRUCT<name STRING, value DOUBLE, lower DOUBLE, upper DOUBLE, failed BOOLEAN, measure STRING, basis STRING, applicability STRING>>)) AS criterion FROM decisions) d ON s._id=d._id
        WHERE d.criterion.name != 'inconsistent_generations' OR s.repeat=0
        GROUP BY s.model,s.speaker,s.language
    """,
    )
    aggregates["summary"] = fg.op(AggregateVoice, name="aggregate_voice")(
        aggregates.speaker,
        aggregates.language,
        aggregates.samples,
        aggregates.passed,
        aggregates.failed,
        aggregates.pending,
        aggregates.hard,
        aggregates.wer,
        aggregates.cer,
        aggregates.utmos,
        aggregates.similarity,
        aggregates.rate,
    )
    comparison = p.view("model_comparison", _comparison_sql(()))
    voices = p.view("voice_comparison", _comparison_sql(("speaker",)))
    return [
        controls,
        languages,
        pronunciation_controls,
        repeats_table,
        contours,
        own,
        decisions,
        aggregates,
        comparison,
        voices,
    ]
