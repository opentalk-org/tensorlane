"""Run caller-owned synthesis and scoring as typed Fieldgraph rows."""

from __future__ import annotations

import hashlib
import json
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
    HARD_GATES,
    AggregateVoice,
    BatchDecisions,
    BatchFeatures,
    CalibrationNode,
    batch_repeat_similarity,
    rank_voices,
)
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
from .types import BenchmarkResult, Checkpoint, Evaluation, ModelT, Review, Suite, SynthFn, Voice


def run_benchmark(
    model: ModelT,
    fn_synth: SynthFn[ModelT],
    *,
    name: str | None = None,
    revision: str | None = None,
    checkpoints: Mapping[str, Checkpoint] | None = None,
    voices: Sequence[Voice] | None = None,
    lang: str = "both",
    suite: Suite = "full",
    repeats: int = 2,
    seed: int = 42,
    output_dir: str | Path | None = None,
    evaluation: Evaluation | None = None,
    categories: Sequence[str] | None = None,
    reviews: dict[str, Review] | None = None,
) -> BenchmarkResult:
    import fieldgraph as fg

    if not callable(fn_synth):
        raise TypeError("fn_synth must be callable")
    if repeats < 2:
        raise ValueError("At least two generations are required for consistency review")
    name = name or (model if isinstance(model, str) else type(model).__name__)
    if not isinstance(name, str) or not name:
        raise ValueError("Model name must be nonempty")
    voices = list(voices) if voices is not None else [Voice()]
    if not voices or len({v.id for v in voices}) != len(voices):
        raise ValueError("Choose distinct, nonempty voice IDs")
    for voice in voices:
        if not voice.id or not voice.languages or set(voice.languages) - {"pl", "en"}:
            raise ValueError("Each voice needs an ID and supported languages")
    evaluation = evaluation or Evaluation()
    if set(evaluation.groups) - set(GROUPS) or len(set(evaluation.groups)) != len(evaluation.groups):
        raise ValueError("Choose distinct supported measurement groups")
    if name == "references" or not re.fullmatch(r"[\w.-]+", name):
        raise ValueError("A model name is letters, digits, '.', '-' and '_', and not 'references'")
    weighted = checkpoints is not None
    if not weighted:
        checkpoints = {name: Checkpoint(revision, lang)}
    elif not checkpoints or not isinstance(model, dict):
        raise ValueError("Checkpoints need a model spec that is a dict, and at least one checkpoint")
    speaker_rows = _speaker_rows(voices)
    tasks, corpus = [], {}
    for entry, checkpoint in checkpoints.items():
        if entry == "references" or not re.fullmatch(r"[\w.-]+", entry):
            raise ValueError("A checkpoint name is letters, digits, '.', '-' and '_', and not 'references'")
        chosen = cases(suite, checkpoint.lang)
        if categories is not None:
            if not categories or set(categories) - {c["category"] for c in chosen}:
                raise ValueError("Unknown or empty case categories")
            chosen = [c for c in chosen if c["category"] in categories]
        chosen = [c for c in chosen if any(c["language"] in v["languages"] for v in speaker_rows)]
        if not chosen:
            raise ValueError("No cases match the configured voice languages")
        corpus.update({c["case_id"]: c for c in chosen})
        tasks += _tasks(speaker_rows, chosen, entry, checkpoint.revision, repeats, seed)
    corpus = list(corpus.values())
    for task in tasks:
        if task["reference_audio"]:
            task["reference_audio"] = Path(task["reference_audio"])
    output = Path(output_dir or tempfile.mkdtemp(prefix="tts-benchmark-")).resolve()
    output.mkdir(parents=True, exist_ok=True)
    started = time.monotonic()
    config = asdict(evaluation)
    config.pop("groups")
    config.pop("cluster")
    config["artifact_hashes"] = {}
    for field in ("utmos_checkpoint", "espeak_library"):
        path = config.get(field)
        if path and Path(path).is_file():
            with Path(path).open("rb") as source:
                config["artifact_hashes"][field] = hashlib.file_digest(source, "sha256").hexdigest()
    p = (
        fg.project("tts-benchmark", cluster=evaluation.cluster)
        if evaluation.cluster
        else fg.project("tts-benchmark", store=str(output / "store"))
    )
    full_scoring = {"acoustic", "asr", "voice", "utmos", "events", "artifacts"} <= set(evaluation.groups)
    referenced = full_scoring and any(v["references"] for v in speaker_rows)
    nodes = _nodes(config, evaluation.groups, full_scoring)
    recordings = _recordings(speaker_rows, evaluation, tasks[0]) if referenced else []
    _requests(p, [*recordings, *tasks], list(checkpoints))
    if referenced:
        _references(p)
    clips = _takes(p, name, list(checkpoints), model, fn_synth, weighted)
    nodes.measure(clips)
    targets = [clips, *(_decision_graph(p) if referenced else [])]
    if evaluation.cluster:
        separate_generation = evaluation.generation_env is not None
        # UTMOS takes seconds per take; alone in its process it does not hold up the other models.
        models = dict(nodes.models)
        mos = models.pop("utmos", None)
        workers = 1 + separate_generation + (mos is not None)
        gpu_share = 1 / workers if evaluation.device == "cuda" else 0
        p.worker(
            "metrics" if separate_generation else "models",
            ops=[*models.values(), *([] if separate_generation else ["synthesize"])],
            env=evaluation.worker_env,
            gpu=gpu_share,
            cpu=evaluation.threads,
            memory="16GB",
        )
        if mos is not None:
            p.worker(
                "mos",
                ops=[mos],
                env=evaluation.worker_env,
                gpu=gpu_share,
                cpu=evaluation.threads,
                memory="8GB",
            )
        if separate_generation:
            p.worker(
                "generation",
                ops=["synthesize"],
                env=evaluation.generation_env,
                gpu=gpu_share,
                cpu=evaluation.threads,
                memory="12GB",
            )
        analysis_ops = [
            *nodes.logic,
            *(
                [
                    "reference_audio",
                    "calibrate_reference",
                    "calibrate_pronunciation",
                    "repeat_identity",
                    "criteria",
                    "aggregate_voice",
                ]
                if referenced
                else []
            ),
        ]
        if analysis_ops:
            p.worker(
                "analysis", ops=analysis_ops, env=evaluation.worker_env, cpu=evaluation.threads, memory="4GB"
            )
    job = p.run(*targets).wait()
    if job.status != "succeeded":
        errors = p.sql("SELECT op,message FROM fg.errors WHERE job = ? LIMIT 3", [job.id]).to_pylist()
        raise RuntimeError(f"Fieldgraph job {job.id}: {job.status}: {job._error}: {errors}")
    calibrations, reference_metrics = _reference_results(p, evaluation) if referenced else ({}, {})
    columns = [
        *tasks[0],
        "value AS generated",
        *evaluation.groups,
        *(["pronunciation"] if full_scoring else []),
    ]
    marks = ",".join("?" * len(checkpoints))
    stored = p.sql(
        f"SELECT _id,{','.join(columns)} FROM clips WHERE model IN ({marks}) ORDER BY _pos", list(checkpoints)
    ).to_pylist()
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
        metrics["expressiveness"] = row["review"].get("expressiveness")
        if (item.get("parameters") or {}).get("task"):
            row["conditioning"] = item["parameters"]
        samples.append(row)
    result = build_result(samples, reviews)
    if full_scoring and calibrations:
        ranked = []
        for entry in checkpoints:
            summaries = [
                dict(r["summary"], model=entry)
                for r in p.sql("SELECT summary FROM voice_results WHERE model = ?", [entry]).to_pylist()
            ]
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
        languages=sorted({c["language"] for c in corpus}),
        models=list(checkpoints),
        model_specs={
            entry: dict(revision=checkpoint.revision, device=str(getattr(model, "device", "")) or None)
            for entry, checkpoint in checkpoints.items()
        },
        speakers=speaker_rows,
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
            "SELECT model,language,takes,generated,wer,cer,utmosv2,voice_similarity,"
            "phonemes_per_second,passed,evaluated FROM model_comparison ORDER BY model,language"
        ).to_pylist()
        result["run"]["model_comparison"] = compared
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
        reference_metrics[r["sha256"]] = dict(speaker=r["speaker"], metrics=metrics, features=r["features"])
    calibrations = {
        r["voice"]: r["thresholds"]
        for r in p.sql("SELECT voice,thresholds FROM voice_calibration").to_pylist()
    }
    return calibrations, reference_metrics


def _tasks(speaker_rows, corpus, name, revision, repeats, seed):
    """The request rows of one model. A checkpoint's name is the id of its row of `mv_checkpoints`."""
    tasks = []
    for case in corpus:
        for original in speaker_rows:
            if case["language"] not in original["languages"]:
                continue
            references = original["references"] or [
                dict(
                    id="reference",
                    audio=original["reference_audio"],
                    text=original["reference_text"],
                    sha256=original.get("reference_sha256"),
                )
            ]
            for reference in references[:1]:
                voice = {
                    **original,
                    "references": [],
                    "reference_audio": reference["audio"],
                    "reference_text": reference["text"],
                    "reference_sha256": reference["sha256"],
                }
                for repeat in range(repeats):
                    row = {
                        **case,
                        "model": name,
                        "revision": revision,
                        "speaker": voice["id"],
                        "speaker_name": voice["name"],
                        "speaker_kind": voice["kind"],
                        "languages": voice["languages"],
                        "reference_id": reference["id"],
                        "reference_audio": reference["audio"],
                        "reference_text": reference["text"],
                        "reference_sha256": reference["sha256"],
                        "parameters": voice["parameters"] or None,
                        "paired_audio": voice["paired_audio"] or None,
                        "seed": seed + repeat,
                        "repeat": repeat,
                        "spoken_references": [case["spoken_text"]],
                    }
                    row.setdefault("length_target", None)
                    row.setdefault("text_family", None)
                    digest = hashlib.sha256(
                        json.dumps(row, sort_keys=True, ensure_ascii=False, allow_nan=False).encode()
                    ).hexdigest()
                    tasks.append(dict(id=digest, **row))
    return tasks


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
    batches = {
        "phonemes": fg.Batch(max_items=64),
        "signal": fg.Batch(max_items=16),
        "phoneme_posteriors": fg.Batch(max_items=8),
        "utmos": fg.Batch(max_items=64, max_wait_ms=100),
    }
    models = {
        name: model(name, batch=batches.get(name, fg.Batch(max_items=16, max_wait_ms=100)))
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


def _requests(p, rows, models):
    """Puts a run's requests into `requests`, the one table of what every model is asked
    to speak and of the reference recordings. The requests of other models stay."""
    requests = p.table(
        "requests", doc="What each model is asked to speak, and the voices' reference recordings."
    )
    stored = {}
    if p.sql("SELECT 1 FROM fg.tables WHERE name = 'requests' AND rows > 0").to_pylist():
        stored = {r["_id"]: r["model"] for r in p.sql("SELECT _id,model FROM requests").to_pylist()}
    wanted = {row["id"] for row in rows}
    for row_id, model in stored.items():
        if model in models and row_id not in wanted:
            requests.delete(row_id)
    added = [row for row in rows if row["id"] not in stored]
    if added:
        requests.append(added)


def _references(p):
    """The reference recordings as rows of `clips`: their audio is the recording itself."""
    import fieldgraph as fg

    asked = p.view("reference_requests", "SELECT * FROM requests WHERE model = 'references'", store=False)
    p.table(
        "clips", fg.op(reference_audio, name="reference_audio")(asked.reference_audio, asked.reference_sha256)
    )


def _takes(p, name, models, model, fn_synth, weighted):
    """The takes of a model as rows of `clips`: its requests, with the audio its synthesis
    op makes as `value`. With checkpoints, each request joins its row of `mv_checkpoints`,
    whose file the op reads as `weights`."""
    import fieldgraph as fg

    chosen = ",".join("'" + entry + "'" for entry in models)
    rows = p.view(
        re.sub(r"\W", "_", name) + "_requests",
        f"SELECT r.*,c.blob AS weights FROM requests r JOIN mv_checkpoints c ON r.model=c._id WHERE r.model IN ({chosen})"
        if weighted
        else f"SELECT * FROM requests WHERE model IN ({chosen})",
        store=False,
    )
    batched = hasattr(fn_synth, "batch")
    node = batch_synthesis_node(model, fn_synth) if batched else synthesis_node(model, fn_synth)
    audio = fg.op(
        node,
        name="synthesize",
        **(
            dict(batch=fg.Batch(max_items=16, max_cost=8000, cost="text_length", max_wait_ms=100))
            if batched
            else {}
        ),
    )(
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
        *([rows.weights] if weighted else []),
    )
    return p.table("clips", audio, doc="Every model's takes and the reference recordings, with their scores.")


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
    decisions = p.view(
        "decisions",
        "SELECT s._id,s.model,s.text,s.value AS generated,s.features,s.acoustic,s.asr,s.voice,s.utmos,s.events,s.artifacts,s.pronunciation,pc.thresholds AS pronunciation_calibration,c.thresholds AS calibration,r.consistency AS repeat_similarity FROM clips s JOIN voice_calibration c ON s.speaker=c.voice JOIN repeats r ON s.model=r.model AND s.speaker=r.speaker AND s.case_id=r.case_id JOIN pronunciation_calibration pc ON s.language=pc.language WHERE s.model <> 'references'",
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
    )
    hard_names = ",".join("'" + name + "'" for name in sorted(HARD_GATES))
    aggregates = p.view(
        "voice_results",
        f"""
        SELECT concat(s.model, ':', s.speaker) AS _id,s.model,s.speaker AS speaker,s.language,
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
    comparison = p.view(
        "model_comparison",
        """
        SELECT concat(s.model, ':', s.language) AS _id,s.model,s.language,
               count(*) AS takes,
               sum(CASE WHEN s.value.status='ok' THEN 1 ELSE 0 END) AS generated,
               avg(CASE WHEN s.value.status='ok' THEN least(CAST(s.asr.wer AS DOUBLE),1.0) ELSE 1.0 END) AS wer,
               avg(CASE WHEN s.value.status='ok' THEN least(CAST(s.asr.cer AS DOUBLE),1.0) ELSE 1.0 END) AS cer,
               avg(CAST(s.utmos.utmosv2 AS DOUBLE)) AS utmosv2,
               avg(CAST(s.voice.voice_similarity AS DOUBLE)) AS voice_similarity,
               avg(CAST(s.asr.phonemes_per_second AS DOUBLE)) AS phonemes_per_second,
               sum(d.passed) AS passed,
               sum(CASE WHEN s.value.status='ok' THEN d.evaluated ELSE d.applicable END) AS evaluated
        FROM clips s JOIN (
            SELECT _id,
                   sum(CASE WHEN c.applicability<>'not_applicable' AND c.failed=false THEN 1 ELSE 0 END) AS passed,
                   sum(CASE WHEN c.applicability<>'not_applicable' AND c.failed IS NOT NULL THEN 1 ELSE 0 END) AS evaluated,
                   sum(CASE WHEN c.applicability<>'not_applicable' THEN 1 ELSE 0 END) AS applicable
            FROM (SELECT _id,unnest(CAST(criteria AS ARRAY<STRUCT<name STRING, value DOUBLE, lower DOUBLE, upper DOUBLE, failed BOOLEAN, measure STRING, basis STRING, applicability STRING>>)) AS c FROM decisions)
            GROUP BY _id
        ) d ON s._id=d._id
        GROUP BY s.model,s.language
    """,
    )
    return [controls, pronunciation_controls, repeats_table, decisions, aggregates, comparison]


def _recordings(speaker_rows, evaluation, request):
    """The voices' reference recordings as request rows: `model` is 'references', the
    recording is `reference_audio`, and `repeat` is its place among the voice's recordings."""
    rows = []
    for voice in speaker_rows:
        for index, ref in enumerate(voice["references"]):
            rows.append(
                dict.fromkeys(request)
                | dict(
                    id=voice["id"] + ":" + ref["id"],
                    model="references",
                    speaker=voice["id"],
                    speaker_name=voice["name"],
                    speaker_kind=voice["kind"],
                    languages=voice["languages"],
                    text=ref["text"],
                    language=voice["languages"][0],
                    seed=evaluation.seed,
                    repeat=index,
                    case_id="reference:" + ref["id"],
                    reference_id=ref["id"],
                    reference_audio=Path(ref["audio"]),
                    reference_text=ref["text"],
                    reference_sha256=ref["sha256"],
                    spoken_references=[ref["text"]],
                )
            )
    return rows
