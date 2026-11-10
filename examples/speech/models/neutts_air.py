"""NeuTTS Air: Neuphonic's 748M speech language model over NeuCodec, English only (no Polish),
Apache 2.0, clones the voice of a reference recording and its transcript.

Status: written from the published API, not run against weights.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, take

MODEL_ID = "neuphonic/neutts-air"
MODEL_REVISION = "3bf9403646f0ca46a3f2250355d2ce4d1f70559c"
WEIGHTS = "model.safetensors"
CODEC_ID = "neuphonic/neucodec"
CODEC_REVISION = "a940021324df13a07f44185f0a17c6dac3698179"


@cache
def load_neutts_air(model_id, revision, checkpoint):
    from huggingface_hub import snapshot_download

    path = snapshot_download(model_id, revision=revision, allow_patterns=["*.json", WEIGHTS])
    tts = neutts(model_id, path)
    if checkpoint is not None:
        from safetensors.torch import load_file

        tts.backbone.load_state_dict(load_file(checkpoint))
    return tts


def neutts(model_id, backbone):
    """NeuTTS over a local backbone (a transformers directory or a GGUF file) and the pinned codec."""
    import torch
    from neucodec import NeuCodec
    from neutts import BACKBONE_LANGUAGE_MAP, NeuTTS

    device = "cuda" if torch.cuda.is_available() else "cpu"
    tts = NeuTTS(
        backbone_repo=backbone,
        backbone_device=device,
        codec_repo=CODEC_ID,
        codec_device=device,
        language=BACKBONE_LANGUAGE_MAP[model_id],
    )
    # NeuTTS loads the codec's `main`; the pinned revision replaces it.
    tts.codec = NeuCodec.from_pretrained(CODEC_ID, revision=CODEC_REVISION).eval().to(device)
    return tts


def neutts_takes(tts, spec, requests):
    """One audio per request, or the exception that take failed with. `infer` takes one text
    per call, so the takes run in a loop."""
    settings = dict(temperature=1.0, top_k=50)
    settings.update(spec.get("inference", {}))
    codes = {}

    def generate(request):
        reference = str(request.voice.reference_audio)
        if reference not in codes:
            codes[reference] = tts.encode_reference(reference)
        tts._seed = request.seed
        # `infer` stops at a 2048-token context without saying so: the cap cannot be observed.
        samples = tts.infer(request.text, codes[reference], request.voice.reference_text, **settings)
        return take("NeuTTS", samples, tts.sample_rate)

    return each(requests, generate)


def batch_neutts_air(spec, requests):
    return neutts_takes(
        load_neutts_air(spec["model_id"], spec["revision"], checkpoint_file(spec)), spec, requests
    )


def synthesize_neutts_air(spec, request):
    (audio,) = batch_neutts_air(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_neutts_air.batch = batch_neutts_air
