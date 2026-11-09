"""Load voice references from a selection export or a small caller-owned manifest."""

import json
from pathlib import Path

from .types import Reference, Voice


def load_voices(path: str | Path) -> list[Voice]:
    path = Path(path).resolve()
    document = json.loads(path.read_text())
    rows = document["voices"] if isinstance(document, dict) else document
    voices = []
    for row in rows:
        refs = row.get("references", row.get("clips", []))
        references = []
        for i, ref in enumerate(refs):
            audio = ref.get("audio") or ref.get("reference_audio")
            text = ref.get("text")
            if not audio or not text:
                raise ValueError(f"{row['id']}: reference {i + 1} needs audio and transcript")
            audio = Path(audio)
            if not audio.is_absolute():
                audio = path.parent / audio
            references.append(Reference(str(ref.get("id", i + 1)), str(audio), text))
        if not references:
            raise ValueError(f"{row['id']}: provide at least one reference clip")
        language = row.get("languages") or [row["language"]]
        voices.append(
            Voice(
                id=row["id"],
                name=row.get("name"),
                languages=tuple(language),
                references=tuple(references),
                parameters=row.get("parameters", {}),
            )
        )
    return voices
