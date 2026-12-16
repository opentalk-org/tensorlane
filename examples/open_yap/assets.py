# /// script
# requires-python = ">=3.11"
# dependencies = ["huggingface-hub>=0.24", "hf-xet>=1.0", "hf-transfer>=0.1.8", "numpy"]
# ///

"""Preimplemented Fieldgraph op for reproducible remote asset fetching (`hf://`, `https://`, `http://`)."""

from __future__ import annotations

import os
import tempfile
import urllib.parse
import urllib.request
from pathlib import Path

_REPO_TYPES = {"datasets": "dataset", "models": "model", "spaces": "space"}


def _is_hf_url(url: str) -> bool:
    host = (urllib.parse.urlparse(url).hostname or "").lower()
    return host == "huggingface.co" or host.endswith(".huggingface.co")


def _parse_hf_uri(uri: str) -> tuple[str, str, str | None, str | None]:
    """Parse `hf://[datasets/|models/|spaces/]<org>/<repo>[@rev][/subpath]`."""
    rest = uri.removeprefix("hf://").strip("/")
    parts = rest.split("/")
    repo_type = "model"
    if parts and parts[0] in _REPO_TYPES:
        repo_type = _REPO_TYPES[parts[0]]
        parts = parts[1:]
    if len(parts) < 2:
        raise ValueError(f"invalid hf:// URI (expected hf://[type/]<org>/<repo>[@rev][/path]): {uri!r}")
    org, repo_rev = parts[0], parts[1]
    if "@" in repo_rev:
        repo, revision = repo_rev.split("@", 1)
    else:
        repo, revision = repo_rev, None
    subpath = "/".join(parts[2:]) if len(parts) > 2 else None
    return repo_type, f"{org}/{repo}", revision, subpath


def _fetch_hf(uri: str, files: list[str] | None) -> Path:
    os.environ.setdefault("HF_HUB_ENABLE_HF_TRANSFER", "1")
    from huggingface_hub import hf_hub_download, snapshot_download

    repo_type, repo_id, revision, subpath = _parse_hf_uri(uri)
    token = os.environ.get("HF_TOKEN") or None
    dest = Path(tempfile.mkdtemp(prefix="fg-asset-"))

    if subpath and not files and "*" not in subpath:
        return Path(
            hf_hub_download(
                repo_id=repo_id,
                filename=subpath,
                repo_type=repo_type,
                revision=revision,
                token=token,
                local_dir=str(dest),
            )
        )

    patterns = list(files) if files else ([subpath] if subpath else None)
    ignore = None if patterns else ["*.h5", "*.msgpack", "*.ot", "*.mlpackage/*"]
    return Path(
        snapshot_download(
            repo_id=repo_id,
            repo_type=repo_type,
            revision=revision,
            allow_patterns=patterns,
            ignore_patterns=ignore,
            token=token,
            local_dir=str(dest),
        )
    )


def _fetch_http(uri: str) -> Path:
    name = Path(urllib.parse.urlparse(uri).path).name or "asset"
    headers: dict[str, str] = {}
    if _is_hf_url(uri) and (token := os.environ.get("HF_TOKEN")):
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(uri, headers=headers)
    dest_dir = Path(tempfile.mkdtemp(prefix="fg-asset-"))
    target = dest_dir / name
    with urllib.request.urlopen(req) as resp, target.open("wb") as out:
        while chunk := resp.read(1 << 20):
            out.write(chunk)
    return target


def asset(uri: str, files: list[str] | None = None) -> Path:
    """Fetch a remote (`hf://`, `https://`, `http://`) asset; Fieldgraph tiers (`~=`/`$=`/`$~=`) own caching."""
    if uri.startswith("hf://"):
        return _fetch_hf(uri, files)
    if uri.startswith(("https://", "http://")):
        return _fetch_http(uri)
    raise ValueError(
        f"unsupported asset URI {uri!r}: only remote URIs (hf://, https://, http://) are allowed "
        "(local filesystem paths break reproducibility)"
    )
