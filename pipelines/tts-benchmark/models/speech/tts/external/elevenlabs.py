"""ElevenLabs hosted text-to-speech API adapter.

Supports both premade voices (`voice_id`) and instant voice cloning from in-memory
`reference_audio: bytes` (cached per content SHA-256 on `self`). Reads `ELEVEN_API_KEY`
from the worker environment and returns mono PCM16 WAV bytes.
"""

import hashlib
import os
import threading
import time

from ....audio.wav import encode_wav_bytes
from ....common.runtime import RefCache

API_BASE = "https://api.elevenlabs.io"
SAMPLE_RATE = 24000
RETRIES = 6
MAX_VOICE_CACHE = 64


class ElevenLabs:
    """Stateful ElevenLabs API op with instance-scoped HTTP session and voice clone cache."""

    def __init__(
        self,
        model_id: str = "eleven_turbo_v2_5",
        stability: float = 0.5,
        similarity_boost: float = 0.75,
        style: float = 0.0,
        speed: float = 1.0,
    ) -> None:
        if not model_id:
            raise ValueError("ElevenLabs `model_id` must be non-empty")
        if not (0.0 <= stability <= 1.0):
            raise ValueError(f"ElevenLabs `stability` must be in [0, 1], got {stability!r}")
        if not (0.0 <= similarity_boost <= 1.0):
            raise ValueError(f"ElevenLabs `similarity_boost` must be in [0, 1], got {similarity_boost!r}")
        if not (0.0 <= style <= 1.0):
            raise ValueError(f"ElevenLabs `style` must be in [0, 1], got {style!r}")
        if speed <= 0.0:
            raise ValueError(f"ElevenLabs `speed` must be positive, got {speed!r}")
        self.model_id = model_id
        self.stability = float(stability)
        self.similarity_boost = float(similarity_boost)
        self.style = float(style)
        self.speed = float(speed)
        self._session = None
        self._cloned_voices: RefCache[str] = RefCache(max_entries=MAX_VOICE_CACHE)
        self._clone_lock = threading.Lock()

    def _get_session(self):
        if self._session is None:
            import requests

            http = requests.Session()
            http.headers["xi-api-key"] = os.environ["ELEVEN_API_KEY"]
            self._session = http
        return self._session

    def _request(self, method: str, path: str, **kwargs):
        http = self._get_session()
        response = None
        for attempt in range(RETRIES):
            response = http.request(method, API_BASE + path, timeout=300, **kwargs)
            if response.status_code != 429 and response.status_code < 500:
                break
            if attempt + 1 < RETRIES:
                time.sleep(2**attempt)
        if response is None or not response.ok:
            status = response.status_code if response is not None else "no-response"
            raise RuntimeError(f"ElevenLabs {method} {path.split('?')[0]}: {status}")
        return response

    def _cloned_voice(self, audio_bytes: bytes) -> str:
        def create_or_lookup(data: bytes) -> str:
            digest = hashlib.sha256(data).hexdigest()[:12]
            name = f"fg-{digest}"
            found = self._request("GET", "/v2/voices", params={"search": name, "page_size": 100}).json()[
                "voices"
            ]
            for voice in found:
                if voice["name"] == name:
                    return voice["voice_id"]
            files = [("files", (f"{name}.wav", data))]
            created = self._request("POST", "/v1/voices/add", data={"name": name}, files=files).json()
            return created["voice_id"]

        with self._clone_lock:
            return self._cloned_voices.get_or_compute(audio_bytes, create_or_lookup)

    def _synthesize_one(
        self,
        row_text: str,
        row_lang: str,
        row_voice: str | None,
        row_ref_audio: bytes | None,
        row_seed: int,
    ) -> bytes:
        import numpy as np

        if not row_lang:
            raise ValueError("ElevenLabs requires a non-empty ISO 639-1 `language` code")
        if row_voice:
            target_voice = row_voice
        elif row_ref_audio is not None:
            target_voice = self._cloned_voice(row_ref_audio)
        else:
            raise ValueError("ElevenLabs requires either `voice_id` or `reference_audio`")

        body = {
            "text": row_text,
            "model_id": self.model_id,
            "language_code": row_lang,
            "seed": int(row_seed) & 0xFFFFFFFF,
            "voice_settings": {
                "stability": self.stability,
                "similarity_boost": self.similarity_boost,
                "style": self.style,
                "speed": self.speed,
            },
        }
        pcm = self._request(
            "POST",
            f"/v1/text-to-speech/{target_voice}?output_format=pcm_{SAMPLE_RATE}",
            json=body,
        ).content
        samples = np.frombuffer(pcm, dtype="<i2").astype(np.float32) / 32768.0
        return encode_wav_bytes(samples, SAMPLE_RATE)

    def __call__(
        self,
        text: list[str],
        language: list[str],
        voice_id: list[str | None],
        reference_audio: list[bytes | None],
        seed: list[int],
    ) -> list[bytes]:
        if not (len(text) == len(language) == len(voice_id) == len(reference_audio) == len(seed)):
            raise ValueError("Mismatched batch lengths")
        if not text:
            return []
        if len(text) > 1:
            raise ValueError("ElevenLabs has no native multi-utterance API")
        return [self._synthesize_one(text[0], language[0], voice_id[0], reference_audio[0], seed[0])]
