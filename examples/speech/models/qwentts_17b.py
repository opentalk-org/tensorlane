"""Qwen3-TTS 1.7B Base: Alibaba's codec language model, 1.7B parameters, 10 languages
(Chinese, English, Japanese, Korean, German, French, Russian, Portuguese, Spanish, Italian;
no Polish), Apache 2.0. Clones the voice of a reference recording and its transcript.

Status: written from the published API, not run against weights.
"""

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.qwentts_06b import load_qwentts_06b, qwentts_takes

MODEL_ID = "Qwen/Qwen3-TTS-12Hz-1.7B-Base"
MODEL_REVISION = "fd4b254389122332181a7c3db7f27e918eec64e3"
WEIGHTS = "model.safetensors"


def load_qwentts_17b(model_id, revision, checkpoint):
    return load_qwentts_06b(model_id, revision, checkpoint)


def batch_qwentts_17b(spec, requests):
    model = load_qwentts_17b(spec["model_id"], spec["revision"], checkpoint_file(spec))

    def generate(request, language, settings):
        reference = request.voice.reference_audio
        return model.generate_voice_clone(
            request.text,
            language=language,
            ref_audio=None if reference is None else str(reference),
            ref_text=request.voice.reference_text,
            **settings,
        )

    return qwentts_takes(spec, requests, generate)


def synthesize_qwentts_17b(spec, request):
    (audio,) = batch_qwentts_17b(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_qwentts_17b.batch = batch_qwentts_17b
