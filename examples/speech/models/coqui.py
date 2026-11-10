"""Coqui XTTS-v2: a 750M GPT over audio codes with a HiFi-GAN decoder, 24 kHz, 17 languages
(Polish and English included), Coqui Public Model License (non-commercial). It clones the
voice of a reference recording (no transcript used).

Status: written from the published API, not run against weights.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "coqui/XTTS-v2"
MODEL_REVISION = "6c2b0d75eae4b7047358e3b6bd9325f857d43f77"
WEIGHTS = "model.pth"
FILES = ["config.json", WEIGHTS, "vocab.json"]


@cache
def load_coqui(model_id, revision, checkpoint):
    import torch
    from huggingface_hub import snapshot_download
    from TTS.tts.configs.xtts_config import XttsConfig
    from TTS.tts.models.xtts import Xtts

    path = snapshot_download(model_id, revision=revision, allow_patterns=FILES)
    config = XttsConfig()
    config.load_json(f"{path}/config.json")
    model = Xtts(config)
    model.load_checkpoint(config, checkpoint_dir=path, checkpoint_path=checkpoint)
    return model.to("cuda" if torch.cuda.is_available() else "cpu")


def batch_coqui(spec, requests):
    """One audio per request, or the exception that take failed with. XTTS generates one
    utterance per call, so the takes run in a loop."""
    model = load_coqui(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(temperature=0.75, length_penalty=1.0, repetition_penalty=5.0, top_k=50, top_p=0.85)
    settings.update(spec.get("inference", {}))
    audio = model.config.audio
    # The GPT stops at `max_gen_mel_tokens` codes of `code_stride_len` samples without saying so.
    cap_s = (model.gpt.max_gen_mel_tokens - 2) * model.gpt.code_stride_len / audio.sample_rate

    def generate(request):
        seed_torch(request.seed)
        samples = model.synthesize(
            request.text, speaker_wav=request.voice.reference_audio, language=request.language, **settings
        )["wav"]
        rate = audio.output_sample_rate
        return take("XTTS-v2", samples, rate, capped=len(samples) >= cap_s * rate)

    return each(requests, generate)


def synthesize_coqui(spec, request):
    (audio,) = batch_coqui(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_coqui.batch = batch_coqui
