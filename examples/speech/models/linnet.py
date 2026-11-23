"""LinnetTTS: VoxRT's 41.4M-parameter model (a 31.5M flow language model and a 9.9M codec
decoder) in a Rust runtime on the CPU. English only (no Polish); code Apache 2.0, weights
under the Linnet Weights License. It does not clone voices (the voice encoder is not
released): `voice.parameters["voice"]` is `linnet-en-f1` or `linnet-en-m1`.

Status: run against the weights on the CPU: 0.6 s per take, 4.2% word error rate on 68 takes.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, take

MODEL_ID = "VoxRT/linnet-en-35m"
MODEL_REVISION = "e672824401e80c20798a3033f888f70d3f635f34"
WEIGHTS = "linnet-en-35m.fp16.safetensors"


@cache
def load_linnet(model_id, revision, checkpoint):
    """The model and its voices by name; a checkpoint is a weights file the runtime reads."""
    from huggingface_hub import snapshot_download
    from linnet_tts import Model

    path = snapshot_download(
        model_id, revision=revision, allow_patterns=[WEIGHTS, "tokenizer.model", "voices/*"]
    )
    model = Model(checkpoint or f"{path}/{WEIGHTS}", f"{path}/tokenizer.model")
    return model, cache(lambda voice: model.load_voice(f"{path}/voices/{voice}.npy"))


def batch_linnet(spec, requests):
    """One audio per request, or the exception that take failed with. A session speaks one
    text, so the takes run in a loop."""
    model, voices = load_linnet(spec["model_id"], spec["revision"], checkpoint_file(spec))
    # 48 s. The runtime's own cap, 300 steps of 80 ms, ends some takes of a 500-character text.
    settings = dict(temp=0.3, cfg=2.0, max_frames=600)
    settings.update(spec.get("inference", {}))

    def generate(request):
        import numpy as np

        voice = voices(request.voice.parameters.get("voice", "linnet-en-f1"))
        session = model.session(voice, seed=request.seed, **settings).prime(request.text)
        chunks = list(session)
        samples = np.concatenate(chunks) if chunks else []
        return take("LinnetTTS", samples, model.sample_rate, capped=session.frames >= settings["max_frames"])

    return each(requests, generate)


def synthesize_linnet(spec, request):
    (audio,) = batch_linnet(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_linnet.batch = batch_linnet
