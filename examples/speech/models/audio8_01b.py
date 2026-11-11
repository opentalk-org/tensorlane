"""Audio8 TTS Preview 0.1B: a 170M dual-autoregressive model on a Falcon-H1 (Mamba and
attention) backbone with the 44.1 kHz Audio8 codec. Its card names Chinese and English, and
German, Spanish, French, Italian, Japanese and Korean as experimental: no Polish. Audio8
Community License v1.0. It clones the voice of a reference recording and its transcript.

Status: run on CUDA from its Transformers code in padded batches of 16: 2.9 s per take after
a 56 s first batch, 0.7% word error rate on 30 English takes.
"""

from examples.speech.models.audio8_realistic import batch_audio8_transformers, load_audio8_realistic

MODEL_ID = "Audio8/Audio8-TTS-Preview-0.1b"
MODEL_REVISION = "8c837020ab800498834038363dea06757872afda"
WEIGHTS = "model.safetensors"


def load_audio8_01b(model_id, revision, checkpoint):
    return load_audio8_realistic(model_id, revision, checkpoint)


def batch_audio8_01b(spec, requests):
    """One audio per request, or the exception that take failed with: the padded batches of
    Audio8 Realistic's Transformers code, whose interface this checkpoint's code shares, with
    this model's sampling defaults. The captured loop of `audio8_fast.py` is for the 0.6B
    architecture only."""
    # 1024 frames are 47 s, as for the 0.6B models: the checkpoint's own default of 512 ends a
    # 500-character text early.
    settings = dict(max_new_tokens=1024, temperature=0.7, top_p=0.9, top_k=50)
    settings.update(spec.get("inference", {}))
    return batch_audio8_transformers({**spec, "inference": settings}, requests)


def synthesize_audio8_01b(spec, request):
    (audio,) = batch_audio8_01b(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_audio8_01b.batch = batch_audio8_01b
