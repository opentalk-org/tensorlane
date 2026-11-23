"""MioTTS 0.6B: Aratako's 0.6B Qwen3 language model that writes MioCodec tokens, English and
Japanese, no Polish, Apache 2.0. It clones the voice of a reference recording (no transcript
used). The code is that of MioTTS 0.1B; only the weights differ.

Status: run on CUDA (RTX 5090), English: 24 takes in batches of 16 in 51 s, 0% word error
rate on sentences.
"""

from examples.speech.models.miotts_01b import batch_miotts_01b, load_miotts_01b

MODEL_ID = "Aratako/MioTTS-0.6B"
MODEL_REVISION = "901ee12c50efd68ea3db6a6780cd29da197cd0da"
WEIGHTS = "model.safetensors"


def load_miotts_06b(model_id, revision, checkpoint):
    return load_miotts_01b(model_id, revision, checkpoint)


def batch_miotts_06b(spec, requests):
    """One audio per request, or the exception that take failed with."""
    return batch_miotts_01b(spec, requests)


def synthesize_miotts_06b(spec, request):
    (audio,) = batch_miotts_06b(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_miotts_06b.batch = batch_miotts_06b
