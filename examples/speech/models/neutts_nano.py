"""NeuTTS Nano: Neuphonic's 229M speech language model over NeuCodec, as its 4-bit GGUF run by
llama.cpp. This is the English model (no Polish; French, German and Spanish are separate
repositories). Its model card names the licence "other", in a `LICENCE` file. It clones the
voice of a reference recording and its transcript.

Status: written from the published API, not run against weights.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.neutts_air import neutts, neutts_takes

MODEL_ID = "neuphonic/neutts-nano-q4-gguf"
MODEL_REVISION = "d775fb6ff95c60a076c68994d9f084473ad9fb86"
WEIGHTS = "neutts-nano-Q4_0.gguf"


@cache
def load_neutts_nano(model_id, revision, checkpoint):
    from huggingface_hub import hf_hub_download

    return neutts(model_id, checkpoint or hf_hub_download(model_id, WEIGHTS, revision=revision))


def batch_neutts_nano(spec, requests):
    return neutts_takes(
        load_neutts_nano(spec["model_id"], spec["revision"], checkpoint_file(spec)), spec, requests
    )


def synthesize_neutts_nano(spec, request):
    (audio,) = batch_neutts_nano(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_neutts_nano.batch = batch_neutts_nano
