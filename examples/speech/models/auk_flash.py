"""AuK-Flash: the 1.53B AuK distilled to 4 flow steps without guidance; the AuK code pins
that recipe for this checkpoint and ignores the sampling settings. Its card names Chinese
and English: no Polish. MIT code and weights, Qwen Research (non-commercial) encoder. It
clones the voice of a reference recording; the transcript only sets the length of the take.

Status: run on CUDA: 0.5 s per take with the GPU to itself after a 30 s first take, 16 GB of GPU
memory while the weights load and 14.5 GB after; 2.4% word error rate on 24 English takes.
"""

from examples.speech.models.auk import batch_auk, load_auk

MODEL_ID = "tencent/AuK-Flash"
MODEL_REVISION = "575b92f0895f75180bf2cbd35f2e176c5732b8ed"
WEIGHTS = "auk_flash.safetensors"


def load_auk_flash(model_id, revision, checkpoint):
    return load_auk(model_id, revision, checkpoint)


def batch_auk_flash(spec, requests):
    """One audio per request, or the exception that take failed with: the loop of `batch_auk`."""
    return batch_auk(spec, requests)


def synthesize_auk_flash(spec, request):
    (audio,) = batch_auk_flash(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_auk_flash.batch = batch_auk_flash
