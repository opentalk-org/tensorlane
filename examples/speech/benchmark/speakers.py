"""Compare speaker encoders on saved benchmark audio, with independent cached nodes."""

from __future__ import annotations

import hashlib
import json
import time
from dataclasses import dataclass
from pathlib import Path

import numpy as np


@dataclass
class Embedding:
    vector: list[float]
    elapsed_s: float


def embedding_node(fn_encode):
    def encode(audio: Path, digest: str, cached: list[float]) -> Embedding:
        started = time.perf_counter()
        encoded = Embedding(cached, 0.0) if cached else fn_encode(str(audio))
        elapsed = encoded.elapsed_s if isinstance(encoded, Embedding) else time.perf_counter() - started
        vector = np.asarray(
            encoded.vector if isinstance(encoded, Embedding) else encoded, dtype=np.float32
        ).reshape(-1)
        norm = float(np.linalg.norm(vector))
        if not np.isfinite(vector).all() or norm < 1e-8:
            raise ValueError("Invalid speaker embedding")
        return Embedding(vector=(vector / norm).tolist(), elapsed_s=elapsed)

    return encode


@dataclass
class Similarity:
    target: float | None
    impostor_max: float | None
    margin: float | None
    nearest: str | None
    target_rank: int | None
    scores: list[float]


def similarity_node(speaker_ids, references):
    matrix = np.asarray(references, dtype=np.float32)

    def score(embedding: Embedding, speaker: str) -> Similarity:
        vector = embedding["vector"] if isinstance(embedding, dict) else embedding.vector
        scores = matrix @ np.asarray(vector)
        order = np.argsort(-scores)
        target = speaker_ids.index(speaker) if speaker in speaker_ids else None
        impostors = [float(v) for i, v in enumerate(scores) if i != target]
        value = float(scores[target]) if target is not None else None
        return Similarity(
            target=value,
            impostor_max=max(impostors) if value is not None and impostors else None,
            margin=value - max(impostors) if value is not None and impostors else None,
            nearest=speaker_ids[int(order[0])],
            target_rank=int(np.flatnonzero(order == target)[0]) + 1 if target is not None else None,
            scores=scores.tolist(),
        )

    return score


def compare_speakers(result, encoders, *, output_dir):
    """encoders maps an encoder name to a callable accepting a WAV path."""
    import soundfile as sf

    import fieldgraph as fg

    output = Path(output_dir).resolve()
    output.mkdir(parents=True, exist_ok=True)
    reference_dir = output / "references"
    reference_dir.mkdir(exist_ok=True)
    references = {}
    for sample in result["samples"]:
        path = sample.get("measurements", {}).get("voice", {}).get("details", {}).get("reference_audio")
        if path:
            references[sample["speaker"]] = path
    if len(references) < 2:
        raise ValueError("At least two reference speakers are required")
    inputs = []
    evaluation = result.get("run", {}).get("evaluation", {})
    reuse_wavlm = (
        evaluation.get("speaker_model") == "microsoft/wavlm-base-plus-sv"
        and evaluation.get("speaker_revision") == "feb593a6c23c1cc3d9510425c29b0a14d2b07b1e"
    )
    for speaker, path in references.items():
        audio, rate = sf.read(path, dtype="float32", always_2d=True)
        for part, data in [
            ("reference", audio),
            ("enroll", audio[: len(audio) // 2]),
            ("probe", audio[len(audio) // 2 :]),
        ]:
            target = reference_dir / (speaker + "-" + part + ".wav")
            sf.write(target, data, rate, subtype="PCM_16")
            inputs.append(dict(id=speaker + ":" + part, speaker=speaker, kind=part, audio=target, cached=[]))
    for sample in result["samples"]:
        if sample["status"] != "ok":
            continue
        cached = (
            sample.get("measurements", {}).get("voice", {}).get("details", {}).get("embedding", [])
            if reuse_wavlm
            else []
        )
        inputs.append(
            dict(
                id=sample["id"],
                speaker=sample["speaker"],
                kind="generated",
                audio=Path(sample["audio"]),
                cached=cached,
            )
        )
    for row in inputs:
        row["digest"] = hashlib.sha256(row["audio"].read_bytes()).hexdigest()
    original_paths = {row["id"]: str(row["audio"]) for row in inputs}
    p = fg.project("speaker-comparison", store=str(output / "store"))
    table = p.table("audio", inputs)
    columns = []
    for name, fn in encoders.items():
        column = "encoder_" + name
        operation = fg.op(embedding_node(fn), name="embed_" + name)
        if name == "wavlm":
            table[column] = operation(table.audio, table.digest, table.cached)
        else:
            table[column] = operation(table.audio, table.digest, [])
        columns.append(column)
    job = p.run(*(table[c] for c in columns)).wait()
    if job.status != "succeeded":
        raise RuntimeError(f"Embedding job {job.id}: {job.status}")
    projection = "id, speaker, kind, digest, " + ", ".join(columns)
    embedded = p.sql("SELECT " + projection + " FROM audio ORDER BY _pos").to_pylist()
    speaker_ids = list(references)
    for column, name in zip(columns, encoders, strict=True):
        vectors = {r["speaker"]: r[column]["vector"] for r in embedded if r["kind"] == "reference"}
        op = fg.op(similarity_node(speaker_ids, [vectors[s] for s in speaker_ids]), name="similarity_" + name)
        table[column + "_score"] = op(table[column], table.speaker)
    job = p.run(*(table[c + "_score"] for c in columns)).wait()
    if job.status != "succeeded":
        raise RuntimeError(f"Similarity job {job.id}: {job.status}")
    projection += ", " + ", ".join(c + "_score" for c in columns)
    rows = p.sql("SELECT " + projection + " FROM audio ORDER BY _pos").to_pylist()
    metadata = {
        s["id"]: {k: s.get(k) for k in ("model", "language", "case_id", "seed", "text_length")}
        for s in result["samples"]
    }
    summary = {}
    for column, name in zip(columns, encoders, strict=True):
        generated = [r for r in rows if r["kind"] == "generated"]
        scored = [r[column + "_score"] for r in generated if r[column + "_score"]["target"] is not None]
        enroll = {r["speaker"]: r[column]["vector"] for r in rows if r["kind"] == "enroll"}
        probes = {r["speaker"]: r[column]["vector"] for r in rows if r["kind"] == "probe"}
        control = (
            np.asarray([probes[s] for s in speaker_ids]) @ np.asarray([enroll[s] for s in speaker_ids]).T
        )
        positive = np.diag(control)
        negative = control[~np.eye(len(control), dtype=bool)]
        groups = {}
        for row in generated:
            info = metadata[row["id"]]
            key = (info["model"], info["language"], row["speaker"], info["case_id"])
            groups.setdefault(key, []).append(row[column]["vector"])
        repeat = [float(np.dot(v[0], v[1])) for v in groups.values() if len(v) == 2]
        times = [r[column]["elapsed_s"] for r in rows if r["kind"] == "reference"]
        summary[name] = dict(
            samples=len(generated),
            referenced_samples=len(scored),
            target_mean=float(np.mean([s["target"] for s in scored])),
            margin_mean=float(np.mean([s["margin"] for s in scored])),
            target_top1=float(np.mean([s["target_rank"] == 1 for s in scored])),
            repeat_mean=float(np.mean(repeat)) if repeat else None,
            extraction_ms=float(np.median(times) * 1000) if times else None,
            reference_top1=float(np.mean(np.argmax(control, axis=1) == np.arange(len(control)))),
            reference_auc=float(
                np.mean(
                    (positive[:, None] > negative[None, :]) + 0.5 * (positive[:, None] == negative[None, :])
                )
            ),
            reference_genuine_mean=float(positive.mean()),
            reference_impostor_mean=float(negative.mean()),
            reference_matrix=control.tolist(),
        )
    for row in rows:
        row["audio"] = original_paths[row["id"]]
        row.pop("cached", None)
        row.update(metadata.get(row["id"], {}))
    comparison = dict(
        framework="fieldgraph",
        store=str(output / "store"),
        speakers=speaker_ids,
        encoders=list(encoders),
        columns=dict(zip(encoders, columns, strict=True)),
        summary=summary,
        rows=rows,
    )
    (output / "results.json").write_text(json.dumps(comparison, allow_nan=False))
    return comparison


def render_speaker_comparison(comparison, *, benchmark, output_dir):
    """Render encoder comparisons without changing the TTS benchmark's chosen metric."""
    import shutil

    output = Path(output_dir)
    assets = output / "audio"
    assets.mkdir(parents=True, exist_ok=True)
    samples = {s["id"]: s for s in benchmark["samples"]}

    def audio_url(path):
        if not path:
            return None
        source = Path(path)
        digest = hashlib.sha256(source.read_bytes()).hexdigest()
        target = assets / (digest + source.suffix)
        if not target.exists():
            try:
                target.hardlink_to(source)
            except OSError:
                shutil.copyfile(source, target)
        return "audio/" + target.name

    repeats = {}
    for row in comparison["rows"]:
        if row["kind"] == "generated":
            repeat_key = (row["model"], row["language"], row["speaker"], row["case_id"])
            repeats.setdefault(repeat_key, []).append(row)
    repeat_scores = {}
    for group in repeats.values():
        if len(group) == 2:
            for name, column in comparison["columns"].items():
                value = float(np.dot(group[0][column]["vector"], group[1][column]["vector"]))
                for row in group:
                    repeat_scores[row["id"], name] = value
    rows = []
    for row in comparison["rows"]:
        item = dict(row)
        for name, column in comparison["columns"].items():
            item[column] = dict(elapsed_s=row[column]["elapsed_s"])
            item[column + "_repeat"] = repeat_scores.get((row["id"], name))
        sample = samples.get(row["id"])
        if sample:
            item["text"] = sample["text"]
            item["audio_url"] = audio_url(sample["audio"])
            reference = (
                sample.get("measurements", {}).get("voice", {}).get("details", {}).get("reference_audio")
            )
            item["reference_url"] = audio_url(reference)
        rows.append(item)
    payload = {**comparison, "rows": rows}
    encoded = json.dumps(payload, allow_nan=False).replace("<", "\\u003c").replace(">", "\\u003e")
    template = Path(__file__).with_name("report") / "speakers.html"
    (output / "index.html").write_text(template.read_text().replace("__DATA__", encoded))
    (output / "results.json").write_text(json.dumps(comparison, allow_nan=False))
    return output / "index.html"
