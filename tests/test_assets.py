"""Unit tests for the preimplemented `fieldgraph.assets.asset` op."""

from __future__ import annotations

import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

from fieldgraph.assets import _is_hf_url, _parse_hf_uri, asset


def test_parse_hf_uri_variants() -> None:
    assert _parse_hf_uri("hf://FireRedTeam/FireRedTTS3@abc123") == (
        "model",
        "FireRedTeam/FireRedTTS3",
        "abc123",
        None,
    )
    assert _parse_hf_uri("hf://datasets/org/ds@main/data/train.parquet") == (
        "dataset",
        "org/ds",
        "main",
        "data/train.parquet",
    )
    assert _parse_hf_uri("hf://org/repo/weights/model.safetensors") == (
        "model",
        "org/repo",
        None,
        "weights/model.safetensors",
    )
    with pytest.raises(ValueError, match="invalid hf:// URI"):
        _parse_hf_uri("hf://only-org")


def test_hf_token_host_gating() -> None:
    assert _is_hf_url("https://huggingface.co/org/repo/resolve/main/a.bin")
    assert _is_hf_url("https://cdn-lfs.huggingface.co/x")
    assert not _is_hf_url("https://evil-huggingface.co/x")
    assert not _is_hf_url("https://example.com/model.safetensors")


def test_asset_rejects_local_paths() -> None:
    with pytest.raises(ValueError, match="only remote URIs"):
        asset("/tmp/weights.safetensors")
    with pytest.raises(ValueError, match="only remote URIs"):
        asset("./local/model")


def test_asset_http_download_and_no_token_leak(monkeypatch: pytest.MonkeyPatch) -> None:
    seen_auth: list[str | None] = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            seen_auth.append(self.headers.get("Authorization"))
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"safetensors-bytes")

        def log_message(self, format: str, *args: object) -> None:
            return

    server = HTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        monkeypatch.setenv("HF_TOKEN", "secret-should-not-leak")
        url = f"http://127.0.0.1:{server.server_address[1]}/model.safetensors"

        p = asset(url)
        assert p.is_file()
        assert p.name == "model.safetensors"
        assert p.read_bytes() == b"safetensors-bytes"
        assert seen_auth == [None]  # HF_TOKEN must NOT be sent to non-HF hosts
    finally:
        server.shutdown()
        server.server_close()
