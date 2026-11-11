"""ZONOS3-Mini (ggml Q4): Zyphra's 800M latent-MoE model (about 100M active per token) as
its Q4/Q8 GGUF, served by the C++ `zonos3-server`; 9 languages (en, fr, de, es, it, pt,
ja, zh, ko), no Polish, Apache 2.0. It clones the voice of a reference recording (no
transcript used) and ships default voices, chosen with `voice.parameters["voice"]`.

Status: run on CUDA (RTX 5090), English: the 136 takes in 44 s (12 s to the first batch of
16 with the weights on disk, then 0.27 s per take), 10.2 GB of GPU memory, word error rate
0.062 on 24 takes (0.00-0.05 outside the numbers and dates texts).
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, take

MODEL_ID = "Zyphra/ZONOS3-Mini"
MODEL_REVISION = "eaac314642440e8f1f497f1505ca376f8e618f2a"
WEIGHTS = "zonos3-ptq.gguf"
COMPANIONS = ["zac-keep2.gguf", "spk-encoder.gguf", "zac-encoder.gguf", "ssl-teacher.gguf", "voices/*"]
SAMPLE_RATE, FRAME_RATE, CODEBOOKS = 44100, 15, 10
LANGUAGES = {"en": "en_us"}


@cache
def load_zonos3_mini(model_id, revision, checkpoint):
    """Starts the server and returns `call(method, route, body)` and the server's process.
    `zonos3-server` comes from PATH: `servers/ggml` of github.com/Zyphra/ZONOS3-Mini at
    b820f6da278862d7c2db3e628d21cbae85983720, built with CMake (`-DGGML_CUDA=ON` for a GPU)."""
    import os
    import secrets
    import shutil
    import socket
    import subprocess
    import tempfile
    from functools import partial

    from huggingface_hub import snapshot_download

    files = [f"gguf/{name}" for name in [WEIGHTS, *COMPANIONS]]
    folder = snapshot_download(model_id, revision=revision, allow_patterns=files) + "/gguf"
    if checkpoint is not None:
        # The server finds the decoder and the encoders beside its backbone file.
        published, folder = folder, tempfile.mkdtemp()
        for name in os.listdir(published):
            os.symlink(checkpoint if name == WEIGHTS else f"{published}/{name}", f"{folder}/{name}")
    with socket.socket() as free:
        free.bind(("127.0.0.1", 0))
        port = str(free.getsockname()[1])
    token = secrets.token_urlsafe(32)
    device = "--gpu" if shutil.which("nvidia-smi") else "--cpu"
    command = ["zonos3-server", f"{folder}/{WEIGHTS}", device, "--host", "127.0.0.1", "--port", port]
    # A worker is stopped with SIGKILL, which runs no exit handler: the kernel kills the server
    # when the thread that started it ends, so that thread is one that lasts as long as the process.
    server = (
        _starter()
        .submit(
            subprocess.Popen,
            ["setpriv", "--pdeathsig", "KILL", *command, "--tts-default-voices-dir", f"{folder}/voices"],
            env={**os.environ, "ZONOS3_ACCESS_TOKEN": token, "ZONOS3_FFMPEG": _decoder()},
        )
        .result()
    )
    call = partial(_call, f"http://127.0.0.1:{port}", token)
    for _ in range(2400):
        try:
            call("GET", "/v2/capabilities")
            return call, server
        except OSError:
            try:
                server.wait(0.25)
                break
            except subprocess.TimeoutExpired:
                pass
    raise RuntimeError(f"zonos3-server did not start (exit status {server.poll()})")


@cache
def _starter():
    from concurrent.futures import ThreadPoolExecutor

    return ThreadPoolExecutor(1)


DECODER = """import sys

import soundfile
import soxr

path, rate, seconds = (sys.argv[sys.argv.index(option) + 1] for option in ("-i", "-ar", "-t"))
samples, source = soundfile.read(path, dtype="float32", always_2d=True)
mono = soxr.resample(samples.mean(axis=1), source, int(rate))[: int(float(seconds) * int(rate))]
sys.stdout.buffer.write(mono.astype("<f4").tobytes())
"""


def _decoder():
    """The program the server runs as FFmpeg to read a reference recording: it is called as
    `-i <file> -ac 1 -ar <rate> -t <seconds> -f f32le -`, and a worker has no FFmpeg."""
    import os
    import shlex
    import sys
    import tempfile

    folder = tempfile.mkdtemp()
    with open(f"{folder}/decode.py", "w") as script:
        script.write(DECODER)
    with open(f"{folder}/ffmpeg", "w") as launcher:
        launcher.write(f'#!/bin/sh\nexec {shlex.quote(sys.executable)} {folder}/decode.py "$@"\n')
    os.chmod(f"{folder}/ffmpeg", 0o755)
    return f"{folder}/ffmpeg"


def _call(url, token, method, route, body=None):
    import json
    import urllib.request

    headers = {
        "Authorization": f"Bearer {token}",
        "X-TTS-Session-ID": token,
        "Content-Type": "application/json",
    }
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(url + route, data, headers, method=method)
    with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(request, timeout=600) as response:
        return response.read()


@cache
def _speaker(call, reference, name):
    """The server's id of a voice: a reference clip cached in the session, or the default voice of that file name."""
    import base64
    import json
    from pathlib import Path

    if reference is not None:
        clip = base64.b64encode(Path(reference).read_bytes()).decode()
        upload = {"speaker_audio_base64": clip, "speaker_audio_name": Path(reference).name}
        return json.loads(call("POST", "/v2/speakers", upload))["id"]
    speakers = json.loads(call("GET", "/v2/speakers"))["speakers"]
    (speaker,) = [row["id"] for row in speakers if Path(row["original_name"] or "").stem == name]
    return speaker


def batch_zonos3_mini(spec, requests):
    """One audio per request, or the exception that take failed with. The server batches
    the requests it holds at once (8 slots), each sampled from its own seed, so the takes
    are sent together; each voice is resolved once before them. A server that died fails the
    batch, not its takes."""
    from concurrent.futures import ThreadPoolExecutor

    import numpy as np

    call, server = load_zonos3_mini(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(temperature=0.75, topk=80, top_p=0.69, max_tokens=2000, speaker_mode="reference")
    settings.update(spec.get("inference", {}))

    def speaker(request):
        reference = request.voice.reference_audio
        name = request.voice.parameters.get("voice", "Wyatt_en-American_M_1")
        return _speaker(call, None if reference is None else str(reference), name)

    def generate(request, speaker):
        if isinstance(speaker, Exception):
            raise speaker
        language = LANGUAGES.get(request.language, request.language)
        body = {
            "text": request.text,
            "language": language,
            "seed": request.seed,
            "speaker_embedding_id": speaker,
        }
        pcm = call("POST", "/v2/generate", {**body, **settings, "stream": False, "format": "pcm"})
        samples = np.frombuffer(pcm, dtype="<f4")
        # A take that used every row holds them all but the 10-codebook delay.
        frames = len(samples) * FRAME_RATE // SAMPLE_RATE
        return take("ZONOS3-Mini", samples, SAMPLE_RATE, capped=frames >= settings["max_tokens"] - CODEBOOKS)

    def attempt(request, speaker):
        (output,) = each([request], lambda request: generate(request, speaker))
        return output

    with ThreadPoolExecutor(8) as pool:
        outputs = list(pool.map(attempt, requests, each(requests, speaker)))
    if server.poll() is not None:
        raise RuntimeError(f"zonos3-server exited with status {server.returncode}")
    return outputs


def synthesize_zonos3_mini(spec, request):
    (audio,) = batch_zonos3_mini(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_zonos3_mini.batch = batch_zonos3_mini
