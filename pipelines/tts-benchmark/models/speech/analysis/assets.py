"""Read-only, revision-pinned model files for isolated workers and standalone scoring."""

import hashlib
from pathlib import Path
import sys
import tempfile
import urllib.request


def installed():
    return Path(sys.prefix) / "share" / "speech-scoring"


def hub():
    root = installed()
    if root.is_dir():
        return {"cache_dir": str(root / "hub"), "local_files_only": True}
    return {}


def checkpoint(name, url, digest, suffix, cache=None):
    """Check existing files too. Only standalone analysis may populate its private cache."""
    root = installed()
    offline = cache is None and root.is_dir()
    if cache is None:
        cache = root if offline else Path.home() / ".cache" / "speech-scoring"
    target = cache / (digest + suffix)

    def verify(path):
        with path.open("rb") as stream:
            if hashlib.file_digest(stream, "sha256").hexdigest() != digest:
                raise ValueError(f"{name} checkpoint hash differs")

    if offline or target.is_file():
        verify(target)
    else:
        cache.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(dir=cache, delete=False) as stream:
            temporary = Path(stream.name)
        try:
            urllib.request.urlretrieve(url, temporary)
            verify(temporary)
            temporary.replace(target)
        finally:
            temporary.unlink(missing_ok=True)
    return target
