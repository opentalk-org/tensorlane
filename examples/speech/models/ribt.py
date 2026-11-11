"""ribt: Municipal Robotics' Rust voice distilled from Kokoro `af_heart`, 54M parameters
(18.65M acoustic + 21.88M one-step flow + 13.5M Vocos), 24 kHz, English only (no Polish),
MIT. It speaks its published voice, or pools a speaker vector from a reference recording
(no transcript used). It has no Python API: each take runs the `ribt-tts` binary.

Status: run on CUDA (RTX 5090): 24 takes in 23 s, 6 processes at a time, 0% to 5% word error
rate on sentences. The binary is built with `ribt_env/ptx_cache.patch`.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, take

MODEL_ID = "municipal-robotics/ribt"
MODEL_REVISION = "901d7cf930f4d24261d0e5a97c1697158be59571"
WEIGHTS = "acoustic.safetensors"
FILES = [WEIGHTS, "norm.txt", "flow.safetensors", "flow_norm.txt", "vocoder.safetensors", "ref.wav"]
SAMPLE_RATE = 24000
# A process holds 1.3 GB of GPU memory for a take of 8 s and 3.5 GB for one of 30 s.
PROCESSES = 6


@cache
def load_ribt(model_id, revision, checkpoint):
    """The `ribt-tts synth` command up to a take's own arguments, and the published voice."""
    from huggingface_hub import snapshot_download

    path = snapshot_download(model_id, revision=revision, allow_patterns=FILES)
    command = ["ribt-tts", "synth", "--run", path, "--ckpt", checkpoint or WEIGHTS]
    command += ["--flow", f"{path}/flow.safetensors", "--voc", f"{path}/vocoder.safetensors"]
    return command, f"{path}/ref.wav"


class DeviceError(RuntimeError):
    """`ribt-tts` lost the GPU: not the failure of one take."""


def batch_ribt(spec, requests):
    """One audio per request, or the exception that take failed with. `ribt-tts` takes one
    seed per process, so each take is its own process, and a process spends about 13 s
    compiling its CUDA programs before 30 ms of synthesis: `PROCESSES` of them run at a
    time. The length is the predicted durations: there is no cap."""
    import os
    import tempfile
    from concurrent.futures import ThreadPoolExecutor

    command, voice = load_ribt(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(nfe=1, shortcut=True, temp=0.3, pitch=1, accent="minnesota")
    settings.update(spec.get("inference", {}))
    options = []
    for name, value in settings.items():
        if value is not False:
            options += [f"--{name}"] if value is True else [f"--{name}", str(value)]

    def generate(request):
        import subprocess
        from pathlib import Path

        import librosa
        import soundfile

        with tempfile.TemporaryDirectory() as folder:
            reference = voice
            if request.voice.reference_audio is not None:
                reference = f"{folder}/reference.wav"
                samples, _ = librosa.load(request.voice.reference_audio, sr=SAMPLE_RATE)
                soundfile.write(reference, samples, SAMPLE_RATE, subtype="PCM_16")
            take_options = ["--ref", reference, "--seed", str(request.seed), "--text", request.text]
            done = subprocess.run(
                command + options + take_options + ["--out-dir", f"{folder}/out"],
                capture_output=True,
                text=True,
                env={**os.environ, "TANG_PTX_CACHE": programs},
            )
            if done.returncode:
                failure = DeviceError if "CUDA_ERROR" in done.stderr else RuntimeError
                raise failure(f"ribt-tts exit {done.returncode}: {done.stderr.strip()[-400:]}")
            (output,) = Path(folder, "out").glob("*.wav")
            samples, sample_rate = soundfile.read(output, dtype="float32")
        return take("ribt", samples, sample_rate)

    # With `ribt_env/ptx_cache.patch` a process reuses the CUDA programs an earlier one compiled.
    programs = os.path.join(tempfile.gettempdir(), "ribt-ptx")
    os.makedirs(programs, exist_ok=True)
    with ThreadPoolExecutor(PROCESSES) as pool:
        outputs = list(pool.map(lambda request: each([request], generate)[0], requests))
    for output in outputs:
        if isinstance(output, DeviceError):
            raise output
    return outputs


def synthesize_ribt(spec, request):
    (audio,) = batch_ribt(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_ribt.batch = batch_ribt
