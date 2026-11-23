"""SteerTTS: a 9.6M duration-based acoustic model with a flow-matching refiner and the Vocos
vocoder (40.8M together; 23.1M with `inference: {"flow": false}`), 24 kHz, English only (no
Polish), CC BY-NC 4.0. It speaks with 2,825 built-in voices (`voice.parameters["voice"]`), or
clones the voice of a reference recording (no transcript used).

Status: written from the published API, not run against weights; the weights repository is
gated, so its package files were read from the code repository instead.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, take

MODEL_ID = "WhissleAI/steer-tts"
MODEL_REVISION = "65ec6a637f4bd9d868064846c69ed85e37d302a0"
WEIGHTS = "model.safetensors"


@cache
def load_steertts(model_id, revision, checkpoint):
    import torch
    from steertts import SteerTTS

    device = "cuda" if torch.cuda.is_available() else "cpu"
    model = SteerTTS.from_pretrained(model_id, revision=revision, device=device)
    if checkpoint is not None:
        from safetensors.torch import load_file

        model.model.load_state_dict(load_file(checkpoint))
    return model


def batch_steertts(spec, requests):
    """One audio per request, or the exception that take failed with. SteerTTS renders one
    request per call, so the takes run in a loop."""
    model = load_steertts(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(flow=True, guidance=1.0, pace=1.0)
    settings.update(spec.get("inference", {}))

    def generate(request):
        reference = request.voice.reference_audio
        samples = model(
            request.text,
            voice=None if reference is not None else request.voice.parameters.get("voice"),
            ref_wav=None if reference is None else str(reference),
            seed=request.seed,
            **settings,
        )
        # A duration predictor sets the length: there is no generation cap to reach.
        return take("SteerTTS", samples, model.sample_rate)

    return each(requests, generate)


def synthesize_steertts(spec, request):
    (audio,) = batch_steertts(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_steertts.batch = batch_steertts
