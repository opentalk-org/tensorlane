"""Qwen3-TTS 0.6B CustomVoice: Alibaba's codec language model with nine preset speakers,
0.6B parameters, 10 languages (Chinese, English, Japanese, Korean, German, French, Russian,
Portuguese, Spanish, Italian; no Polish), Apache 2.0. Fixed voices, no cloning.

Status: written from the published API, not run against weights.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "Qwen/Qwen3-TTS-12Hz-0.6B-CustomVoice"
MODEL_REVISION = "85e237c12c027371202489a0ec509ded67b5e4b5"
WEIGHTS = "model.safetensors"
LANGUAGES = {"pl": "Polish", "en": "English"}
SETTINGS = dict(
    do_sample=True,
    top_k=50,
    top_p=1.0,
    temperature=0.9,
    repetition_penalty=1.05,
    subtalker_dosample=True,
    subtalker_top_k=50,
    subtalker_top_p=1.0,
    subtalker_temperature=0.9,
    max_new_tokens=2048,
)
# The 12 Hz speech tokenizer decodes one codec token to 1920 samples at 24 kHz.
TOKEN_SAMPLES = 1920


@cache
def load_qwentts_06b(model_id, revision, checkpoint):
    import torch
    from huggingface_hub import snapshot_download
    from qwen_tts import Qwen3TTSModel

    device = "cuda" if torch.cuda.is_available() else "cpu"
    path = snapshot_download(model_id, revision=revision)
    model = Qwen3TTSModel.from_pretrained(
        path, device_map=device, dtype=torch.bfloat16 if device == "cuda" else torch.float32
    )
    if checkpoint is not None:
        from safetensors.torch import load_file

        model.model.load_state_dict(load_file(checkpoint))
    return model


def qwentts_takes(spec, requests, generate):
    """One audio per request, or the exception that take failed with. Qwen3-TTS takes a list
    of texts, but samples the whole batch from one generator, so the takes run in a loop,
    each from its own seed. `generate(request, language, settings)` is the model's call."""
    settings = dict(SETTINGS)
    settings.update(spec.get("inference", {}))

    def one(request):
        seed_torch(request.seed)
        (wav,), sample_rate = generate(request, LANGUAGES[request.language], settings)
        capped = len(wav) >= (settings["max_new_tokens"] - 1) * TOKEN_SAMPLES
        return take("Qwen3-TTS", wav, sample_rate, capped=capped)

    return each(requests, one)


def batch_qwentts_06b(spec, requests):
    model = load_qwentts_06b(spec["model_id"], spec["revision"], checkpoint_file(spec))

    def generate(request, language, settings):
        speaker = request.voice.parameters.get("voice", "ryan")
        return model.generate_custom_voice(request.text, speaker=speaker, language=language, **settings)

    return qwentts_takes(spec, requests, generate)


def synthesize_qwentts_06b(spec, request):
    (audio,) = batch_qwentts_06b(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_qwentts_06b.batch = batch_qwentts_06b
