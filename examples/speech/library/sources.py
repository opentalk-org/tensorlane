"""yt-dlp, Hugging Face and Wikipedia sources. Row producers yield; network access happens
on calls. HF datasets are read in streaming mode, so memory stays bounded."""
import hashlib
import json
from pathlib import Path
from typing import Iterator
from .files import digest, inspect_audio, output_path
from .types import Audio, LabeledVoice, Recording, SearchHit, Video, WikiArticle, from_row


def search(query: str, snapshot: str) -> Iterator[SearchHit]:
    """Channels in the top 50 results. snapshot labels the observation; it is NOT
    historical YouTube access."""
    import yt_dlp
    with yt_dlp.YoutubeDL({"quiet": True, "extract_flat": True}) as ydl:
        result = ydl.extract_info(f"ytsearch50:{query}", download=False)
    seen = set()
    for row in result["entries"]:
        channel = row and row.get("channel_id")
        if channel and channel not in seen:
            seen.add(channel)
            yield SearchHit(channel)


def channel_videos(channel_id: str, snapshot: str) -> Iterator[Video]:
    import yt_dlp
    with yt_dlp.YoutubeDL({"quiet": True, "extract_flat": True}) as ydl:
        result = ydl.extract_info(f"https://www.youtube.com/channel/{channel_id}/videos", download=False)
    for row in result["entries"]:
        if not row or row.get("duration") is None:
            continue
        revision = hashlib.sha256(json.dumps({
            "snapshot": snapshot, "id": row["id"], "duration": row["duration"],
            "title": row.get("title", ""), "description": row.get("description", ""),
        }, sort_keys=True).encode()).hexdigest()
        yield Video(row["id"], channel_id, row.get("title", ""), row.get("description", ""),
                    float(row["duration"]), revision)


def youtube_audio(video_id: str, revision: str) -> Audio:
    """Fetch current audio. The caller must persist bytes to retain this revision."""
    import yt_dlp
    output = output_path(".wav")
    with yt_dlp.YoutubeDL({
        "quiet": True, "format": "bestaudio/best",
        "outtmpl": str(output.with_suffix(".%(ext)s")),
        "postprocessors": [{"key": "FFmpegExtractAudio", "preferredcodec": "wav"}],
    }) as ydl:
        ydl.download([f"https://www.youtube.com/watch?v={video_id}"])
    return inspect_audio(output)


def hf_rows(dataset: str, revision: str, split: str) -> Iterator[dict]:
    """Raw rows with every column; each audio column becomes an Audio file. A dataset `id`
    column becomes the row key; otherwise rows are keyed by position."""
    from datasets import Audio as HFAudio, load_dataset
    data = load_dataset(dataset, revision=revision, split=split, streaming=True)
    audio_columns = [name for name, kind in data.features.items() if isinstance(kind, HFAudio)]
    for name in audio_columns:
        data = data.cast_column(name, HFAudio(decode=False))
    for index, row in enumerate(data):
        for name in audio_columns:
            item = row[name]
            if item.get("bytes") is not None:
                path = output_path(Path(item.get("path") or "audio.wav").suffix or ".wav")
                path.write_bytes(item["bytes"])
            elif item.get("path") and Path(item["path"]).is_file():
                path = Path(item["path"])
            else:
                raise ValueError(f"Dataset {dataset} row {index}: no materialized audio in {name}")
            row[name] = inspect_audio(path)
        if "id" in row:
            row["id"] = str(row["id"])
        yield row


def _text(value) -> str | None:
    return None if value is None or str(value).strip() == "" else str(value)


def hf_recording(row: dict, dataset: str, revision: str, audio_column: str,
                 text_column: str | None, speaker_column: str | None) -> Recording:
    """A raw HF row in the common format; the other columns stay in `extra` as strings."""
    audio = from_row(Audio, row[audio_column])
    identity = str(row["id"]) if row.get("id") is not None else digest(Path(audio.data))
    speaker = _text(row.get(speaker_column)) if speaker_column else None
    used = {audio_column, text_column, speaker_column, "id"}
    extra = {k: v if isinstance(v, str) else json.dumps(v, default=str)
             for k, v in row.items() if k not in used and not k.startswith("_")}
    return Recording(identity, dataset, revision,
                     f"{dataset}:{speaker}" if speaker else f"{dataset}:{identity}", audio,
                     _text(row.get(text_column)) if text_column else None, speaker, extra)


def hf_emotions(row: dict, audio_column: str, emotion_column: str | None,
                speaker_column: str | None, age_column: str | None,
                gender_column: str | None) -> Iterator[LabeledVoice]:
    """One labeled example, or nothing when the row has no emotion, age or gender label."""
    def label(column):
        return _text(row.get(column)) if column else None
    emotion, age, gender = label(emotion_column), label(age_column), label(gender_column)
    if emotion is None and age is None and gender is None:
        return
    yield LabeledVoice(from_row(Audio, row[audio_column]), emotion, label(speaker_column), age, gender)


def wikipedia(language: str, revision: str) -> Iterator[WikiArticle]:
    """revision is an available Wikimedia dump date, e.g. 20231101."""
    from datasets import load_dataset
    data = load_dataset("wikimedia/wikipedia", f"{revision.replace('-', '')}.{language}",
                        split="train", streaming=True)
    for row in data:
        yield WikiArticle(str(row["id"]), row["text"])
