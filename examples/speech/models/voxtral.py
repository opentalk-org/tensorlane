"""Voxtral 4B TTS: Mistral's 4B flow-matching model on a Ministral 3B language model, run
by vLLM-Omni's server as its model card deploys it; 9 languages (en, fr, es, pt, it, nl,
de, ar, hi), no Polish, CC-BY-NC 4.0. The published weights hold no audio encoder, so they
cannot clone: a voice is one of the 20 presets of the repository, chosen with
`voice.parameters["voice"]`.

Status: run on CUDA with the voices `casual_male`, `neutral_female` and `neutral_male`: 102
takes in calls of 16 in 234 s, 210 s of it the start of the server, none failed, 13.6 GB of
GPU memory; word error rate 7.4% (fillers added to texts of one to three words).
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import take

MODEL_ID = "mistralai/Voxtral-4B-TTS-2603"
MODEL_REVISION = "b81be46c3777f88621676791b512bb01dc1cb970"
WEIGHTS = "consolidated.safetensors"
SAMPLE_RATE, FRAME_RATE = 24000, 12.5
# The memory of the language model stage's attention cache, beside 7.9 GB of weights. The
# package's own configuration fills 0.8 of the GPU, whatever other processes hold.
MEMORY = {"0": {"kv_cache_memory_bytes": 2 << 30}}
# Requests the server decodes together.
ROWS = 16
START_SECONDS = 900


@cache
def load_voxtral(model_id, revision, checkpoint):
    """A vLLM-Omni server of the model as a child process, and its address. The engine starts
    its stages as processes that import the entry point of their parent, so it cannot run
    inside a benchmark worker."""
    import atexit
    import json
    import os
    import socket
    import subprocess
    import sys
    import tempfile
    import time
    import urllib.request

    from huggingface_hub import snapshot_download

    path = snapshot_download(model_id, revision=revision)
    if checkpoint is not None:
        # The engine's stage processes read the weights file of the model directory.
        published, path = path, tempfile.mkdtemp()
        for name in os.listdir(published):
            os.symlink(checkpoint if name == WEIGHTS else f"{published}/{name}", f"{path}/{name}")
    with socket.socket() as free:
        free.bind(("127.0.0.1", 0))
        port = free.getsockname()[1]
    command = [sys.executable, "-m", "vllm_omni.entrypoints.cli.main", "serve", path, "--omni"]
    command += ["--host", "127.0.0.1", "--port", str(port), "--stage-overrides", json.dumps(MEMORY)]
    # Measuring the memory of the CUDA graphs (0.08 GB) takes 140 s of the start.
    server = subprocess.Popen(command, env={**os.environ, "VLLM_MEMORY_PROFILER_ESTIMATE_CUDAGRAPHS": "0"})
    atexit.register(server.terminate)
    address = f"http://127.0.0.1:{port}"
    deadline = time.monotonic() + START_SECONDS
    while True:
        try:
            urllib.request.urlopen(f"{address}/health", timeout=5).close()
            return server, address
        except OSError:
            pass
        if time.monotonic() > deadline:
            server.terminate()
            raise TimeoutError(f"the Voxtral server did not start within {START_SECONDS} s")
        try:
            raise RuntimeError(f"the Voxtral server exited with status {server.wait(timeout=1)}")
        except subprocess.TimeoutExpired:
            pass


def batch_voxtral(spec, requests):
    """One audio per request, or the exception that take failed with. The server decodes
    the requests of a call together, each with its own seed."""
    import io
    import json
    import urllib.error
    import urllib.request
    from concurrent.futures import ThreadPoolExecutor

    import soundfile

    server, address = load_voxtral(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(max_tokens=2048)
    settings.update(spec.get("inference", {}))

    def generate(request):
        body = dict(
            input=request.text,
            voice=request.voice.parameters.get("voice", "casual_male"),
            response_format="wav",
            seed=request.seed,
            max_new_tokens=settings["max_tokens"],
        )
        call = urllib.request.Request(
            f"{address}/v1/audio/speech", json.dumps(body).encode(), {"Content-Type": "application/json"}
        )
        try:
            with urllib.request.urlopen(call, timeout=START_SECONDS) as response:
                samples, sample_rate = soundfile.read(io.BytesIO(response.read()), dtype="float32")
        except urllib.error.HTTPError as error:
            return RuntimeError(
                f"Voxtral answered {error.code}: {error.read().decode(errors='replace')[:500]}"
            )
        except Exception as error:
            return error
        # The language model emits one audio frame per token.
        capped = len(samples) >= (settings["max_tokens"] - 1) * SAMPLE_RATE / FRAME_RATE
        return take("Voxtral", samples, sample_rate, capped=capped)

    with ThreadPoolExecutor(ROWS) as pool:
        outputs = list(pool.map(generate, requests))
    if server.poll() is not None:
        # The server failed, not the takes: every later call in this process fails too.
        raise RuntimeError(f"the Voxtral server exited with status {server.returncode}")
    return outputs


def synthesize_voxtral(spec, request):
    (audio,) = batch_voxtral(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_voxtral.batch = batch_voxtral
