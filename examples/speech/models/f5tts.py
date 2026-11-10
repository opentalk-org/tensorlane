"""F5-TTS v1 Base: SWivid's 330M flow-matching model with the Vocos vocoder, 24 kHz, Chinese
and English, no Polish, CC-BY-NC 4.0. It clones the voice of a reference recording and its
transcript.

Status: written from the published API, not run against weights.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, take

MODEL_ID = "SWivid/F5-TTS"
MODEL_REVISION = "84e5a410d9cead4de2f847e7c9369a6440bdfaca"
WEIGHTS = "F5TTS_v1_Base/model_1250000.safetensors"
VOCODER = ("charactr/vocos-mel-24khz", "0feb3fdd929bcd6649e0e7c5a688cf7dd012ef21")


@cache
def load_f5tts(model_id, revision, checkpoint):
    import torch
    from f5_tts.api import F5TTS
    from huggingface_hub import hf_hub_download, snapshot_download

    return F5TTS(
        model="F5TTS_v1_Base",
        ckpt_file=checkpoint or hf_hub_download(model_id, WEIGHTS, revision=revision),
        vocoder_local_path=snapshot_download(VOCODER[0], revision=VOCODER[1]),
        device="cuda" if torch.cuda.is_available() else "cpu",
    )


def batch_f5tts(spec, requests):
    """One audio per request, or the exception that take failed with. `infer` takes one
    text per call, so the takes run in a loop."""
    model = load_f5tts(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(nfe_step=32, cfg_strength=2, sway_sampling_coef=-1, speed=1.0)
    settings.update(spec.get("inference", {}))

    def generate(request):
        voice = request.voice
        # The take lasts as long as `infer` computes from the two texts: it has no cap to reach.
        samples, rate, _ = model.infer(
            ref_file=str(voice.reference_audio),
            ref_text=voice.reference_text,
            gen_text=request.text,
            seed=request.seed,
            **settings,
        )
        return take("F5-TTS", [] if samples is None else samples, rate)

    return each(requests, generate)


def synthesize_f5tts(spec, request):
    (audio,) = batch_f5tts(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_f5tts.batch = batch_f5tts
