"""ZONOS3-Mini (ggml Q4/Q8): Zyphra's 800M latent-MoE model (~100M active per token), served
by `zonos3-server`; 9 languages (en, fr, de, es, it, pt, ja, zh, ko), no Polish, Apache 2.0.

Supports both voice cloning from `reference_audio` bytes (cached via `RefCache`) and built-in
voices via `voice_id`, against either a local `zonos3-server` launched from `model_dir` or an
already-running remote server specified by `base_url`. Local servers use the installed
`ffmpeg` or the executable selected by `ZONOS3_FFMPEG`.
"""

from __future__ import annotations

import atexit
import base64
import hashlib
import http.client
import json
import os
import queue
import secrets
import shutil
import socket
import subprocess
import tempfile
import threading
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from urllib.parse import urlparse

from ....audio.wav import encode_wav_bytes
from ....common.runtime import GenerationLimitError, RefCache
from ..inference import single_only

WEIGHTS = "zonos3-ptq.gguf"
SAMPLE_RATE = 44100
FRAME_RATE = 15
CODEBOOKS = 10
DEFAULT_VOICE = "Wyatt_en-American_M_1"
_SUPPORTED_LANGUAGES = frozenset({"en", "fr", "de", "es", "it", "pt", "ja", "zh", "ko"})
_LANGUAGE_MAP: dict[str, str] = {"en": "en_us"}


def _normalize_language(lang: str) -> str:
    code = lang.strip().lower().replace("_", "-").split("-")[0]
    if code not in _SUPPORTED_LANGUAGES:
        raise ValueError(f"ZONOS3-Mini supports only {sorted(_SUPPORTED_LANGUAGES)}, got language={lang!r}")
    return _LANGUAGE_MAP.get(code, code)


class Zonos3Mini:
    """Stateful ZONOS3-Mini op managing a local `zonos3-server` or remote API session."""

    def __init__(
        self,
        model_dir: Path | None = None,
        checkpoint: Path | None = None,
        base_url: str | None = None,
        access_token: str | None = None,
        temperature: float = 0.75,
        topk: int = 80,
        top_p: float = 0.69,
        max_tokens: int = 2000,
        speaker_mode: str = "reference",
        default_voice: str = DEFAULT_VOICE,
        concurrency: int = 8,
        timeout_s: float = 600.0,
        max_cache_entries: int = 64,
    ) -> None:
        if model_dir is None and base_url is None:
            raise ValueError(
                "Zonos3Mini requires either `model_dir` (local server) or `base_url` (remote server)"
            )
        if temperature <= 0.0:
            raise ValueError(f"Zonos3Mini `temperature` must be positive, got {temperature!r}")
        if topk < 0:
            raise ValueError(f"Zonos3Mini `topk` must be >= 0, got {topk!r}")
        if not (0.0 < top_p <= 1.0):
            raise ValueError(f"Zonos3Mini `top_p` must be in (0, 1], got {top_p!r}")
        if max_tokens <= CODEBOOKS:
            raise ValueError(f"Zonos3Mini `max_tokens` must be > {CODEBOOKS}, got {max_tokens!r}")
        if not speaker_mode.strip():
            raise ValueError("Zonos3Mini `speaker_mode` must be non-empty")
        if not default_voice.strip():
            raise ValueError("Zonos3Mini `default_voice` must be non-empty")
        if concurrency < 1:
            raise ValueError(f"Zonos3Mini `concurrency` must be >= 1, got {concurrency!r}")
        if timeout_s <= 0.0:
            raise ValueError(f"Zonos3Mini `timeout_s` must be positive, got {timeout_s!r}")
        if max_cache_entries < 1:
            raise ValueError(f"Zonos3Mini `max_cache_entries` must be >= 1, got {max_cache_entries!r}")

        self.model_dir = None if model_dir is None else Path(model_dir)
        self.checkpoint = None if checkpoint is None else Path(checkpoint)
        self.base_url = base_url
        self.access_token = access_token
        self.temperature = float(temperature)
        self.topk = int(topk)
        self.top_p = float(top_p)
        self.max_tokens = int(max_tokens)
        self.speaker_mode = speaker_mode
        self.default_voice = default_voice
        self.concurrency = int(concurrency)
        self.timeout_s = float(timeout_s)
        self.max_cache_entries = int(max_cache_entries)

        self._scheme: str = "http"
        self._host: str = "127.0.0.1"
        self._port: int = 0
        self._token: str = access_token or ""
        self._server: subprocess.Popen | None = None
        self._starter: ThreadPoolExecutor | None = None
        self._checkpoint_dir: tempfile.TemporaryDirectory[str] | None = None
        self._ref_cache: RefCache[str] = RefCache(max_entries=self.max_cache_entries)
        self._voice_cache: OrderedDict[str, str] = OrderedDict()
        self._cache_lock = threading.Lock()
        self._conn_pool: queue.LifoQueue[http.client.HTTPConnection] = queue.LifoQueue(
            maxsize=self.concurrency
        )
        self._atexit_registered = False
        self._ready = False

    def _borrow_conn(self) -> http.client.HTTPConnection:
        try:
            return self._conn_pool.get_nowait()
        except queue.Empty:
            conn_cls = http.client.HTTPSConnection if self._scheme == "https" else http.client.HTTPConnection
            return conn_cls(self._host, self._port, timeout=self.timeout_s)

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

    def _start(self) -> None:
        if self.base_url is not None:
            parsed = urlparse(self.base_url)
            self._scheme = parsed.scheme or "http"
            self._host = parsed.hostname or "127.0.0.1"
            self._port = parsed.port or (443 if self._scheme == "https" else 80)
            self._token = self.access_token or ""
            if not self._atexit_registered:
                atexit.register(self.close)
                self._atexit_registered = True
            self._ready = True
            return

        assert self.model_dir is not None
        if not self.model_dir.is_dir():
            raise FileNotFoundError(f"ZONOS3-Mini model directory not found at {self.model_dir}")
        decoder_bin = shutil.which(os.environ.get("ZONOS3_FFMPEG", "ffmpeg"))
        if decoder_bin is None:
            raise FileNotFoundError("ZONOS3-Mini requires ffmpeg on PATH or an executable ZONOS3_FFMPEG")

        try:
            folder = self.model_dir / "gguf"
            if not folder.is_dir():
                folder = self.model_dir
            weights = self.checkpoint if self.checkpoint is not None else folder / WEIGHTS
            if not weights.is_file():
                raise FileNotFoundError(f"ZONOS3-Mini checkpoint not found at {weights}")
            if self.checkpoint is not None:
                self._checkpoint_dir = tempfile.TemporaryDirectory(prefix="zonos3-ckpt-")
                link_dir = Path(self._checkpoint_dir.name)
                for entry in folder.iterdir():
                    if entry.name != WEIGHTS:
                        (link_dir / entry.name).symlink_to(entry.resolve())
                (link_dir / WEIGHTS).symlink_to(weights.resolve())
                folder = link_dir

            with socket.socket() as free:
                free.bind(("127.0.0.1", 0))
                port = int(free.getsockname()[1])

            token = self.access_token or secrets.token_urlsafe(32)
            device = "--gpu" if shutil.which("nvidia-smi") else "--cpu"
            command = [
                "setpriv",
                "--pdeathsig",
                "KILL",
                "zonos3-server",
                str(folder / WEIGHTS),
                device,
                "--host",
                "127.0.0.1",
                "--port",
                str(port),
                "--tts-default-voices-dir",
                str(folder / "voices"),
            ]
            self._starter = ThreadPoolExecutor(max_workers=1)
            self._server = self._starter.submit(
                subprocess.Popen,
                command,
                env={
                    **os.environ,
                    "ZONOS3_ACCESS_TOKEN": token,
                    "ZONOS3_FFMPEG": decoder_bin,
                },
            ).result()
            self._scheme = "http"
            self._host = "127.0.0.1"
            self._port = port
            self._token = token
            if not self._atexit_registered:
                atexit.register(self.close)
                self._atexit_registered = True

            for _ in range(2400):
                try:
                    self._request("GET", "/v2/capabilities")
                    self._ready = True
                    return
                except (OSError, http.client.HTTPException):
                    try:
                        self._server.wait(0.25)
                        break
                    except subprocess.TimeoutExpired:
                        pass
            status = self._server.poll()
            raise RuntimeError(f"zonos3-server did not start (exit status {status})")
        except BaseException:
            self.close()
            raise

    def _request(self, method: str, route: str, body: dict | None = None) -> bytes:
        headers = {
            "Content-Type": "application/json",
            "Connection": "keep-alive",
        }
        if self._token:
            headers["Authorization"] = f"Bearer {self._token}"
            headers["X-TTS-Session-ID"] = self._token
        payload = None if body is None else json.dumps(body).encode("utf-8")
        for attempt in range(2):
            conn = self._borrow_conn()
            try:
                conn.request(method, route, body=payload, headers=headers)
                response = conn.getresponse()
                data = response.read()
                self._return_conn(conn)
                if response.status >= 400:
                    raise RuntimeError(
                        f"zonos3-server {method} {route} failed ({response.status}): {data[:200]!r}"
                    )
                return data
            except (http.client.HTTPException, OSError):
                conn.close()
                if attempt == 1:
                    raise
        raise RuntimeError(f"zonos3-server {method} {route} failed unexpectedly")

    def _speaker_id(self, ref_bytes: bytes | None, voice_name: str | None) -> str:
        if ref_bytes is not None:

            def upload(data: bytes) -> str:
                digest = hashlib.sha256(data).hexdigest()
                payload = {
                    "speaker_audio_base64": base64.b64encode(data).decode("ascii"),
                    "speaker_audio_name": f"{digest[:16]}.wav",
                }
                return str(json.loads(self._request("POST", "/v2/speakers", payload))["id"])

            with self._cache_lock:
                return self._ref_cache.get_or_compute(ref_bytes, upload)

        name = (voice_name or self.default_voice).strip()
        if not name:
            raise ValueError("ZONOS3-Mini voice name must be non-empty")
        with self._cache_lock:
            cached = self._voice_cache.get(name)
            if cached is not None:
                self._voice_cache.move_to_end(name)
                return cached
            speakers = json.loads(self._request("GET", "/v2/speakers"))["speakers"]
            matches = [row["id"] for row in speakers if Path(row["original_name"] or "").stem == name]
            if len(matches) != 1:
                raise ValueError(f"ZONOS3-Mini expected 1 voice named {name!r}, found {len(matches)}")
            speaker_id = str(matches[0])
            self._voice_cache[name] = speaker_id
            if len(self._voice_cache) > self.max_cache_entries:
                self._voice_cache.popitem(last=False)
            return speaker_id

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
        if self._starter is not None:
            self._starter.shutdown(wait=False)
            self._starter = None
        if self._checkpoint_dir is not None:
            self._checkpoint_dir.cleanup()
            self._checkpoint_dir = None
        # Speaker IDs are scoped to one server session.
        self._voice_cache.clear()
        self._ref_cache = RefCache(max_entries=self.max_cache_entries)
        self._ready = False

    def __call__(
        self,
        text: list[str],
        language: list[str],
        voice_id: list[str | None],
        reference_audio: list[bytes | None],
        seed: list[int],
    ) -> list[bytes]:
        single_only("zonos3_mini", text, language, voice_id, reference_audio, seed)
        if not text:
            return []
        import numpy as np

        lang = _normalize_language(language[0])
        if not self._ready:
            self._start()

        body = {
            "text": text[0],
            "language": lang,
            "seed": int(seed[0]),
            "speaker_embedding_id": self._speaker_id(reference_audio[0], voice_id[0]),
            "temperature": self.temperature,
            "topk": self.topk,
            "top_p": self.top_p,
            "max_tokens": self.max_tokens,
            "speaker_mode": self.speaker_mode,
            "stream": False,
            "format": "pcm",
        }
        pcm = self._request("POST", "/v2/generate", body)
        if self._server is not None and self._server.poll() is not None:
            raise RuntimeError(f"zonos3-server exited with status {self._server.returncode}")
        samples = np.frombuffer(pcm, dtype="<f4")
        frames = len(samples) * FRAME_RATE // SAMPLE_RATE
        if frames >= self.max_tokens - CODEBOOKS:
            raise GenerationLimitError("ZONOS3-Mini reached its generation limit")
        if not samples.size:
            raise RuntimeError("ZONOS3-Mini returned no audio")
        return [encode_wav_bytes(samples, SAMPLE_RATE)]
