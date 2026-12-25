"""Voxtral 4B TTS: Mistral's 4B flow-matching model on a Ministral 3B language model, run
by a local vLLM-Omni server; 9 languages (en, fr, es, pt, it, nl, de, ar, hi), no Polish,
CC-BY-NC 4.0.

Loads weights strictly from `model_dir` (and optional `checkpoint`), enforces explicit
`precision` via vLLM `--dtype`, validates language and input lengths, and reuses a local server for single requests.
The HTTP protocol provides no evidence of true batched neural inference.
"""

from __future__ import annotations

import atexit
import http.client
import io
import json
import os
import queue
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Literal

from ....audio.wav import encode_wav_bytes
from ....common.runtime import GenerationLimitError

WEIGHTS = "consolidated.safetensors"
SAMPLE_RATE = 24000
FRAME_RATE = 12.5
_KV_CACHE_MEMORY_BYTES = 2 << 30
_START_TIMEOUT_S = 900
_MAX_WORKERS = 1
_DTYPE_MAP: dict[str, str] = {
    "bf16": "bfloat16",
    "fp16": "float16",
    "fp32": "float32",
}
_SUPPORTED_LANGUAGES = frozenset({"en", "fr", "es", "pt", "it", "nl", "de", "ar", "hi"})
VoxtralPrecision = Literal["bf16", "fp16", "fp32"]


def _normalize_language(lang: str) -> str:
    code = lang.strip().lower().replace("_", "-").split("-")[0]
    if code not in _SUPPORTED_LANGUAGES:
        raise ValueError(f"Voxtral supports only {sorted(_SUPPORTED_LANGUAGES)}, got language={lang!r}")
    return code


class Voxtral:
    """Stateful Voxtral 4B TTS op backed by a local vLLM-Omni child server."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: VoxtralPrecision = "bf16",
        default_voice: str = "casual_male",
        max_tokens: int = 2048,
    ) -> None:
        if precision not in _DTYPE_MAP:
            raise ValueError(
                f"Voxtral does not support precision {precision!r}; expected one of {tuple(_DTYPE_MAP)}"
            )
        if not default_voice.strip():
            raise ValueError("Voxtral `default_voice` must be non-empty")
        if max_tokens < 2:
            raise ValueError(f"Voxtral `max_tokens` must be >= 2, got {max_tokens!r}")

        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision: VoxtralPrecision = precision
        self.default_voice = default_voice
        self.max_tokens = int(max_tokens)

        self._server: subprocess.Popen | None = None
        self._port: int = 0
        self._tmpdir: tempfile.TemporaryDirectory[str] | None = None
        self._conn_pool: queue.LifoQueue[http.client.HTTPConnection] = queue.LifoQueue(maxsize=_MAX_WORKERS)
        self._atexit_registered = False

    def _borrow_conn(self, timeout: float) -> http.client.HTTPConnection:
        try:
            conn = self._conn_pool.get_nowait()
            conn.timeout = timeout
            if conn.sock is not None:
                conn.sock.settimeout(timeout)
            return conn
        except queue.Empty:
            return http.client.HTTPConnection("127.0.0.1", self._port, timeout=timeout)

    def _return_conn(self, conn: http.client.HTTPConnection) -> None:
        try:
            self._conn_pool.put_nowait(conn)
        except queue.Full:
            conn.close()

    def _drain_conn_pool(self) -> None:
        while True:
            try:
                self._conn_pool.get_nowait().close()
            except queue.Empty:
                break

    def _http_request(
        self,
        method: str,
        path: str,
        payload: bytes | None = None,
        headers: dict[str, str] | None = None,
        timeout: float = float(_START_TIMEOUT_S),
    ) -> tuple[int, bytes]:
        req_headers = {"Connection": "keep-alive"}
        if headers:
            req_headers.update(headers)
        for attempt in range(2):
            conn = self._borrow_conn(timeout)
            try:
                conn.request(method, path, body=payload, headers=req_headers)
                resp = conn.getresponse()
                data = resp.read()
                self._return_conn(conn)
                return resp.status, data
            except (http.client.HTTPException, OSError):
                conn.close()
                if attempt == 1:
                    raise
        raise RuntimeError("Voxtral HTTP request failed unexpectedly")

    def close(self) -> None:
        self._drain_conn_pool()
        if self._server is not None:
            if self._server.poll() is None:
                self._server.terminate()
                try:
                    self._server.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    self._server.kill()
                    self._server.wait(timeout=5)
            self._server = None
        if self._tmpdir is not None:
            self._tmpdir.cleanup()
            self._tmpdir = None
        self._port = 0

    def _start(self) -> subprocess.Popen:
        if self._server is not None and self._server.poll() is None and self._port > 0:
            return self._server

        if not self.model_dir.is_dir():
            raise FileNotFoundError(f"Voxtral model directory not found at {self.model_dir}")
        if self.checkpoint is not None and not self.checkpoint.is_file():
            raise FileNotFoundError(f"Voxtral checkpoint not found at {self.checkpoint}")

        self.close()
        try:
            serve_dir = self.model_dir
            if self.checkpoint is not None:
                self._tmpdir = tempfile.TemporaryDirectory(prefix="voxtral-ckpt-")
                folder = Path(self._tmpdir.name)
                for item in self.model_dir.iterdir():
                    if item.name != WEIGHTS:
                        (folder / item.name).symlink_to(item)
                (folder / WEIGHTS).symlink_to(self.checkpoint)
                serve_dir = folder

            with socket.socket() as free:
                free.bind(("127.0.0.1", 0))
                port = int(free.getsockname()[1])

            stage_overrides = json.dumps({"0": {"kv_cache_memory_bytes": _KV_CACHE_MEMORY_BYTES}})
            command = [
                sys.executable,
                "-m",
                "vllm_omni.entrypoints.cli.main",
                "serve",
                str(serve_dir),
                "--omni",
                "--dtype",
                _DTYPE_MAP[self.precision],
                "--host",
                "127.0.0.1",
                "--port",
                str(port),
                "--stage-overrides",
                stage_overrides,
            ]
            server = subprocess.Popen(
                command,
                env={**os.environ, "VLLM_MEMORY_PROFILER_ESTIMATE_CUDAGRAPHS": "0"},
            )
            self._server = server
            self._port = port
            if not self._atexit_registered:
                atexit.register(self.close)
                self._atexit_registered = True

            deadline = time.monotonic() + _START_TIMEOUT_S
            while True:
                try:
                    status, _ = self._http_request("GET", "/health", timeout=5.0)
                    if status == 200:
                        return server
                except (OSError, http.client.HTTPException):
                    pass
                if time.monotonic() > deadline:
                    raise TimeoutError(f"Voxtral server did not start within {_START_TIMEOUT_S} s")
                try:
                    exit_code = server.wait(timeout=1)
                    raise RuntimeError(f"Voxtral server exited with status {exit_code}")
                except subprocess.TimeoutExpired:
                    pass
        except BaseException:
            self.close()
            raise

    def __call__(
        self,
        text: list[str],
        language: list[str],
        voice_id: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        if not (len(text) == len(language) == len(voice_id) == len(seed)):
            raise ValueError("Mismatched batch lengths")
        if not text:
            return []
        if len(text) > 1:
            raise NotImplementedError("voxtral exposes only single-item inference")
        for lang in language:
            _normalize_language(lang)

        import soundfile

        server = self._start()

        def _request_one(item: tuple[str, str | None, int]) -> bytes:
            item_text, item_voice, item_seed = item
            voice = (item_voice or self.default_voice).strip()
            if not voice:
                raise ValueError("Voxtral voice name must be non-empty")
            body = {
                "input": item_text,
                "voice": voice,
                "response_format": "wav",
                "seed": int(item_seed),
                "max_new_tokens": self.max_tokens,
            }
            status, data = self._http_request(
                "POST",
                "/v1/audio/speech",
                payload=json.dumps(body).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                timeout=float(_START_TIMEOUT_S),
            )
            if status >= 400:
                detail = data.decode(errors="replace")[:500]
                raise RuntimeError(f"Voxtral answered {status}: {detail}")
            samples, sample_rate = soundfile.read(io.BytesIO(data), dtype="float32")
            if len(samples) >= (self.max_tokens - 1) * SAMPLE_RATE / FRAME_RATE:
                raise GenerationLimitError("Voxtral reached its generation limit")
            return encode_wav_bytes(samples, int(sample_rate))

        outputs = [_request_one((text[0], voice_id[0], seed[0]))]
        if server.poll() is not None:
            raise RuntimeError(f"Voxtral server exited with status {server.returncode}")
        return outputs
