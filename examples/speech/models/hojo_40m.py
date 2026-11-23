"""Hojo-TTS-Light 40M: HojoAI's 84.5M ONNX model (40.4M language model, 13.3M fine model,
30.8M decoder) at 24 kHz, Chinese and English (no Polish), Apache 2.0. It does not clone:
it speaks with one of 15 fixed voices, named by `voice.parameters["voice"]`.

Status: written from the published API, not run against weights.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, take

MODEL_ID = "HojoAI/Hojo-TTS-Light-40M"
MODEL_REVISION = "c3cf21c77dc04b220aa4dabe20fc59e66a2a5485"
WEIGHTS = "Hojo-TTS-Light-40M-llm.onnx"
CODE = "HojoAI/Hojo-TTS-Light"
CODE_REVISION = "7b2c674b0b02a979670a9496c9ed471ff99c05cf"


@cache
def load_hojo_40m(model_id, revision, checkpoint):
    return hojo_model("Hojo-TTS-Light-40M", model_id, revision, checkpoint)


def hojo_model(folder, model_id, revision, checkpoint):
    """The runtime of one size. HojoAI publishes it as the file `onnx_model.py` of its code
    repository, not as a package, so it is read from there at the pinned commit."""
    import types
    import urllib.request

    import onnxruntime
    from huggingface_hub import snapshot_download

    url = f"https://raw.githubusercontent.com/{CODE}/{CODE_REVISION}/{folder}/onnx_model.py"
    runtime = types.ModuleType("onnx_model")
    runtime.__file__ = url
    with urllib.request.urlopen(url) as response:
        exec(compile(response.read(), url, "exec"), runtime.__dict__)
    provider = "cuda" if "CUDAExecutionProvider" in onnxruntime.get_available_providers() else "cpu"
    if provider == "cuda":
        onnxruntime.preload_dlls(cuda=True, cudnn=True)
    model = runtime.HojoTTSLightOnnx(snapshot_download(model_id, revision=revision), provider=provider)
    if checkpoint is not None:
        model.lm = runtime._build_ort_session(checkpoint, provider)
    return model


def batch_hojo_40m(spec, requests):
    """One audio per request, or the exception that take failed with. The runtime generates
    one utterance per call, so the takes run in a loop."""
    model = load_hojo_40m(spec["model_id"], spec["revision"], checkpoint_file(spec))
    return hojo_takes(
        "Hojo-TTS-Light 40M",
        model,
        spec,
        requests,
        lambda request: dict(voice=request.voice.parameters.get("voice", "hojo_en_m_02")),
    )


def hojo_takes(name, model, spec, requests, voice):
    settings = dict(
        max_new_tokens=2048, min_new_tokens=10, temperature=0.8, top_p=0.95, repetition_penalty=1.1
    )
    settings.update(spec.get("inference", {}))

    def generate(request):
        samples = model.generate(request.text, seed=request.seed, **voice(request), **settings)
        # `generate` returns audio alone: one token is one hop, so a full budget of tokens is the cap.
        capped = len(samples) >= settings["max_new_tokens"] * model.istft.hop_length
        return take(name, samples, model.sample_rate, capped=capped)

    return each(requests, generate)


def synthesize_hojo_40m(spec, request):
    (audio,) = batch_hojo_40m(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_hojo_40m.batch = batch_hojo_40m
