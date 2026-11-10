"""IndexTTS-2.5: bilibili's 0.97B autoregressive model with emotion control at 22.05 kHz,
Chinese, English, Japanese, Spanish and Arabic (no Polish: an unknown language code is read
as the model's "common" token), bilibili Model License, clones the voice of a reference
recording (no transcript used).

Status: written from the published API, not run against weights; the package fetches its
auxiliary models (w2v-BERT, CAM++, BigVGAN) itself, at no pinned revision.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.indextts import index_model, index_takes

MODEL_ID = "IndexTeam/IndexTTS-2.5"
MODEL_REVISION = "c39ce5ba981572cb187443877ff559dfb246ce63"
WEIGHTS = "gpt.pth"


@cache
def load_indextts25(model_id, revision, checkpoint):
    from indextts.infer_v2_5 import IndexTTS2

    return index_model(IndexTTS2, model_id, revision, checkpoint, use_bf16=True)


def batch_indextts25(spec, requests):
    """One audio per request, or the exception that take failed with. IndexTTS generates
    one utterance per call, so the takes run in a loop."""
    model = load_indextts25(spec["model_id"], spec["revision"], checkpoint_file(spec))
    return index_takes("IndexTTS-2.5", model, spec, requests, lambda request: {"lang": request.language})


def synthesize_indextts25(spec, request):
    (audio,) = batch_indextts25(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_indextts25.batch = batch_indextts25
