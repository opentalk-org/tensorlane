"""Warm per-weight sessions, bounded packing and stable scatter for independent TTS rows."""

import os
import shutil
from collections import defaultdict
from collections.abc import Callable
from pathlib import Path
from tempfile import TemporaryDirectory

from .batching import packs


def _retain_file(source, destination):
    """Keep weights across dispatch cleanup without duplicating checkpoint data."""
    try:
        os.link(source, destination)
    except OSError:
        # A read-only mount (e.g. FUSE) may not support links to the worker's temp directory.
        shutil.copyfile(source, destination)


class Synthesis:
    """One provider per operation. Weight directories are immutable input blobs."""

    def __init__(self, provider: Callable, max_rows: int = 32, char_budget: int = 8192):
        self.provider = provider
        self.max_rows = max_rows
        self.char_budget = char_budget
        self.bundle = self.session = self._weights = None

    def close(self):
        self.session = self.bundle = None
        if self._weights is not None:
            self._weights.cleanup()
            self._weights = None

    def _load(self, key, handle):
        self.close()
        path = Path(handle)
        try:
            if isinstance(key, bytes):
                # Blob paths are scoped to one dispatch. A warm backend may open
                # files lazily, after the worker has deleted that directory.
                self._weights = TemporaryDirectory(prefix="tts-weights-")
                retained = Path(self._weights.name) / path.name
                if path.is_dir():
                    shutil.copytree(path, retained, copy_function=_retain_file)
                else:
                    _retain_file(path, retained)
                path = retained
            self.session = self.provider(path)
            self.bundle = key
        except BaseException:
            self.close()
            raise

    def render(self, weights, **columns) -> list[bytes]:
        if any(len(col) != len(weights) for col in columns.values()):
            raise ValueError("unaligned synthesis input")
        groups = defaultdict(list)
        for i, handle in enumerate(weights):
            # Each worker cell has a distinct lazy handle, even for the same
            # descriptor. Calling Path(handle) here would unpack once per row.
            descriptor = getattr(handle, "descriptor", None)
            key = Path(handle) if descriptor is None else bytes(descriptor)
            groups[key].append(i)
        result = [None] * len(weights)
        for key, rows in groups.items():
            if key != self.bundle:
                self._load(key, weights[rows[0]])
            lengths = [len(columns["text"][i]) for i in rows]
            for group in packs(lengths, self.max_rows, self.char_budget):
                indices = [rows[i] for i in group]
                args = {key: [col[i] for i in indices] for key, col in columns.items()}
                audio = self.session(**args)
                for i, wav in zip(indices, audio, strict=True):
                    if not isinstance(wav, bytes) or wav[:4] != b"RIFF" or wav[8:12] != b"WAVE":
                        raise ValueError("expected WAV bytes from synthesis")
                    result[i] = wav
        return result
