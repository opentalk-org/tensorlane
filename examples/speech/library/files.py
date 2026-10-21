"""Local file utilities, not a graph runtime or distributed artifact store."""
import hashlib
import json
import subprocess
import tempfile
from pathlib import Path
from .types import Audio, Model


def output_path(suffix: str) -> Path:
    """Each call owns a unique directory; callers own output lifetime/cleanup."""
    return Path(tempfile.mkdtemp(prefix="speech-node-")) / f"output{suffix}"


def inspect_audio(path: str | Path) -> Audio:
    path = Path(path).resolve()
    info = json.loads(subprocess.run([
        "ffprobe", "-v", "error", "-select_streams", "a:0",
        "-show_entries", "stream=sample_rate,channels,duration:format=duration",
        "-of", "json", str(path),
    ], check=True, capture_output=True, text=True).stdout)
    stream = info["streams"][0]
    rate = int(stream["sample_rate"])
    duration = stream.get("duration") or info["format"].get("duration")
    if duration in (None, "N/A"):
        raise ValueError(f"Cannot determine duration: {path}")
    return Audio(path, rate, int(stream["channels"]), round(float(duration)*rate))


def convert(source: Audio, *options: str) -> Audio:
    output = output_path(".wav")
    subprocess.run([
        "ffmpeg", "-nostdin", "-v", "error", "-y", "-i", str(source.data),
        *map(str, options), "-c:a", "pcm_f32le", str(output),
    ], check=True)
    return inspect_audio(output)


def digest(path: Path) -> str:
    with path.open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


def materialize(model: Model, repo: str | None = None) -> str:
    """A local directory/file for this model: local paths as is, Hub repos downloaded at
    model.revision. Backends whose loaders ignore revisions load from this instead."""
    if Path(model.location).exists():
        return str(model.location)
    if model.revision is None:
        return str(model.location)          # unpinned Hub name: the backend resolves it
    from huggingface_hub import snapshot_download
    return snapshot_download(repo or str(model.location), revision=model.revision)
