"""KittenTTS Nano 0.1: KittenML's 15M-parameter ONNX model (developer preview), English only
(no Polish), Apache 2.0. It does not clone voices: `voice.parameters["voice"]` names one of
its eight fixed voices (`expr-voice-2-m` ... `expr-voice-5-f`). It runs on the CPU.

Status: run against the weights on the CPU: 0.9 s per take, 13% word error rate on 96 takes.
Sentences transcribe at 0-6%. The 0.1 package cuts 0.21 s from the start and 0.42 s from the
end of what the graph returns, which leaves 0.1-0.8 s of a text of one to three words, and
it does not split a text: one past 512 tokens (about 490 characters) is a take at the cap.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, take

MODEL_ID = "KittenML/kitten-tts-nano-0.1"
MODEL_REVISION = "7d99aae46867223af52d5ea16d076d8839ce1a2e"
WEIGHTS = "kitten_tts_nano_v0_1.onnx"
SAMPLE_RATE = 24000
THREADS = 8
TOKENS = 512


def kitten_onnx(model_id, revision, checkpoint, weights):
    """The `kittentts` ONNX model of one revision; a checkpoint is the ONNX file itself."""
    import json

    import onnxruntime
    from huggingface_hub import hf_hub_download
    from kittentts.onnx_model import KittenTTS_1_Onnx

    with open(hf_hub_download(model_id, "config.json", revision=revision)) as file:
        config = json.load(file)
    model = KittenTTS_1_Onnx(
        model_path=checkpoint or hf_hub_download(model_id, weights, revision=revision),
        voices_path=hf_hub_download(model_id, config["voices"], revision=revision),
        **{key: config[key] for key in ("speed_priors", "voice_aliases") if key in config},
    )
    # The package's session takes one thread per core: on 96 cores, 8.4 s for 7 s of speech against 0.6 s.
    options = onnxruntime.SessionOptions()
    options.intra_op_num_threads = THREADS
    model.session = onnxruntime.InferenceSession(model.model_path, options)
    return model


def kitten_takes(name, model, voice, defaults, spec, requests, capped=lambda text, voice: False):
    """One audio per request, or the exception that take failed with. The model takes one
    text per call, so the takes run in a loop. The ONNX graph has no seed input and no
    length setting: `request.seed` does not drive a take (the graph draws its own noise, so
    two takes of one text differ), and no cap can be observed."""
    settings = dict(defaults)
    settings.update(spec.get("inference", {}))

    def generate(request):
        chosen = request.voice.parameters.get("voice", voice)
        if capped(request.text, chosen):
            return take(name, [], SAMPLE_RATE, capped=True)
        return take(name, model.generate(request.text, voice=chosen, **settings), SAMPLE_RATE)

    return each(requests, generate)


@cache
def load_kittentts(model_id, revision, checkpoint):
    return kitten_onnx(model_id, revision, checkpoint, WEIGHTS)


def batch_kittentts(spec, requests):
    model = load_kittentts(spec["model_id"], spec["revision"], checkpoint_file(spec))

    # The 0.1 package sends a text to the graph whole, and the graph fails past its 512 positions.
    def capped(text, voice):
        return model._prepare_inputs(text, voice, 1.0)["input_ids"].shape[1] > TOKENS

    return kitten_takes(
        "KittenTTS Nano 0.1", model, "expr-voice-2-m", dict(speed=1.0), spec, requests, capped
    )


def synthesize_kittentts(spec, request):
    (audio,) = batch_kittentts(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_kittentts.batch = batch_kittentts
