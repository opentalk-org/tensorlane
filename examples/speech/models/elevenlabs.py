"""ElevenLabs text to speech, a hosted service: `spec["model_id"]` names its model
(`eleven_v4_turbo`, `eleven_v3`). Both speak Polish and English and clone a voice from one
recording (instant voice cloning); the account's premade voices are the built-in ones. The
service does not publish weights or revisions: the same model id may sound different later.

The API key is the worker's environment variable `ELEVEN_API_KEY`, never part of the spec.
A reference recording is cloned once into the account, as the voice named `fg-<first 12 hex
of its SHA-256>`, and every later take of any model reuses it. A take of a built-in voice
names the premade voice's id as `voice.parameters["voice"]`.

Status: run against the service (eleven_v4_turbo and eleven_v3, one Polish text each).
"""

import hashlib
import threading
from functools import cache

from examples.speech.models.takes import take

API = "https://api.elevenlabs.io"
SAMPLE_RATE = 24000
CONCURRENCY = 4
RETRIES = 6
_cloning = threading.Lock()


@cache
def session():
    import os

    import requests

    http = requests.Session()
    http.headers["xi-api-key"] = os.environ["ELEVEN_API_KEY"]
    return http


def call(method, path, **kwargs):
    """The response of one API call. Rate limits and server errors are retried with backoff;
    any other error fails the call with the service's message."""
    import time

    for attempt in range(RETRIES):
        response = session().request(method, API + path, timeout=300, **kwargs)
        if response.status_code != 429 and response.status_code < 500:
            break
        time.sleep(2**attempt)
    if not response.ok:
        raise RuntimeError(
            f"ElevenLabs {method} {path.split('?')[0]}: {response.status_code} {response.text[:300]}"
        )
    return response


@cache
def cloned_voice(path):
    """The account's voice cloned from the recording at `path`, made on first use."""
    with open(path, "rb") as source:
        data = source.read()
    name = f"fg-{hashlib.sha256(data).hexdigest()[:12]}"
    with _cloning:
        found = call("GET", "/v2/voices", params=dict(search=name, page_size=100)).json()["voices"]
        for voice in found:
            if voice["name"] == name:
                return voice["voice_id"]
        files = [("files", (f"{name}.wav", data))]
        return call("POST", "/v1/voices/add", data=dict(name=name), files=files).json()["voice_id"]


def batch_elevenlabs(spec, requests):
    """One audio per request, or the exception that take failed with. The service speaks one
    text per call, so the takes run side by side, `CONCURRENCY` at a time."""
    from concurrent.futures import ThreadPoolExecutor

    import numpy as np

    def generate(request):
        voice = request.voice
        voice_id = voice.parameters.get("voice") if voice.parameters else None
        if not voice_id:
            voice_id = cloned_voice(str(voice.reference_audio))
        body = dict(
            text=request.text, model_id=spec["model_id"], language_code=request.language, seed=request.seed
        )
        body.update(spec.get("inference", {}))
        pcm = call(
            "POST", f"/v1/text-to-speech/{voice_id}?output_format=pcm_{SAMPLE_RATE}", json=body
        ).content
        # The service returns whole takes: there is no cap to reach.
        return take("ElevenLabs", np.frombuffer(pcm, dtype="<i2").astype(np.float32) / 32768, SAMPLE_RATE)

    def one(request):
        try:
            return generate(request)
        except Exception as error:
            return error

    with ThreadPoolExecutor(CONCURRENCY) as pool:
        return list(pool.map(one, requests))


def synthesize_elevenlabs(spec, request):
    (audio,) = batch_elevenlabs(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_elevenlabs.batch = batch_elevenlabs
