"""DramaBox: Resemble AI's expressive dialogue model, a fine-tune of the 3.3B audio half of
LTX-2.3 with a Gemma 3 12B prompt encoder, 48 kHz, English only, no Polish, LTX-2 Community
License (non-commercial). It clones the voice of a reference recording (no transcript used);
without one the prompt alone decides the voice.

Status: written from the published API, not run against weights.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.cosyvoice import checkout
from examples.speech.models.takes import each, take

MODEL_ID = "ResembleAI/Dramabox"
MODEL_REVISION = "404f967f653fa1170dc15a9d1ddd3fdb9a0a842d"
WEIGHTS = "dramabox-dit-v1.safetensors"
COMPONENTS = "dramabox-audio-components.safetensors"
ENCODER = ("unsloth/gemma-3-12b-it-bnb-4bit", "826e729dbaeea4ecb143738eed2bcf3539ebf7bf")
CODE = ("resemble-ai/DramaBox", "b6120855f60c22c4a795a3e6e1f3abc4f13c0d55")
PROMPT = 'A person speaks clearly, "{}"'


@cache
def load_dramabox(model_id, revision, checkpoint):
    import sys

    import torch
    from huggingface_hub import snapshot_download

    sys.path.insert(0, f"{checkout(*CODE)}/src")
    from inference_server import TTSServer

    path = snapshot_download(model_id, revision=revision, allow_patterns=[WEIGHTS, COMPONENTS])
    return TTSServer(
        checkpoint=checkpoint or f"{path}/{WEIGHTS}",
        full_checkpoint=f"{path}/{COMPONENTS}",
        gemma_root=snapshot_download(ENCODER[0], revision=ENCODER[1]),
        device="cuda" if torch.cuda.is_available() else "cpu",
        compile_model=False,
    )


def batch_dramabox(spec, requests):
    """One audio per request, or the exception that take failed with. The server generates
    one prompt per call, so the takes run in a loop."""
    import tempfile

    import soundfile

    server = load_dramabox(spec["model_id"], spec["revision"], checkpoint_file(spec))
    # `denoise_ref` would fetch the RE-USE denoiser, a download nothing pins.
    settings = dict(cfg_scale=2.5, stg_scale=1.5, duration_multiplier=1.1, denoise_ref=False)
    settings.update(spec.get("inference", {}))

    def generate(request):
        reference = request.voice.reference_audio
        # The take lasts as long as the server estimates from the prompt: it has no cap to reach.
        with tempfile.NamedTemporaryFile(suffix=".wav") as output:
            server.generate_to_file(
                prompt=PROMPT.format(request.text),
                output=output.name,
                voice_ref=None if reference is None else str(reference),
                seed=request.seed,
                **settings,
            )
            samples, rate = soundfile.read(output.name, dtype="float32", always_2d=True)
        return take("DramaBox", samples.mean(axis=1), rate)

    return each(requests, generate)


def synthesize_dramabox(spec, request):
    (audio,) = batch_dramabox(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_dramabox.batch = batch_dramabox
