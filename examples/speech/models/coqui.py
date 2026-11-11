"""Coqui XTTS-v2: a 750M GPT over audio codes with a HiFi-GAN decoder, 24 kHz, 17 languages
(Polish and English included), Coqui Public Model License (non-commercial). It clones the
voice of a reference recording (no transcript used).

Status: run against the weights on CUDA, on a GPU that other jobs used at the same time:
2.4 s per take after a 20 s first take, 15.5 minutes projected for 374 takes. Word error
rate 9% in English and 8% in Polish on 48 takes, most of it spoken numbers that the
recognizer writes as digits; one take of 48 was silent. The package's DeepSpeed fast path
(`use_deepspeed`) was not tried.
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


@cache
def _voice(model_id, revision, checkpoint, reference):
    """The conditioning of a reference recording, which `synthesize` computes for every call."""
    model = load_coqui(model_id, revision, checkpoint)
    config = model.config
    voice = model.clone_voice(
        reference,
        gpt_cond_len=config.gpt_cond_len,
        gpt_cond_chunk_len=config.gpt_cond_chunk_len,
        max_ref_length=config.max_ref_len,
        sound_norm_refs=config.sound_norm_refs,
    )
    return voice["gpt_conditioning_latents"], voice["speaker_embedding"]


def batch_coqui(spec, requests):
    """One audio per request, or the exception that take failed with. XTTS generates one
    utterance per call, so the takes run in a loop. A text over the language's character
    limit (250 in English, 224 in Polish) is split at its sentences, as the model provides."""
    from unittest.mock import patch

    key = spec["model_id"], spec["revision"], checkpoint_file(spec)
    model = load_coqui(*key)
    settings = dict(temperature=0.75, length_penalty=1.0, repetition_penalty=5.0, top_k=50, top_p=0.85)
    settings.update(spec.get("inference", {}))
    gpt_generate = model.gpt.generate

    def generate(request):
        # The GPT stops each sentence at `max_gen_mel_tokens` codes without saying so.
        codes = []

        def counted(*arguments, **options):
            made = gpt_generate(*arguments, **options)
            codes.append(made.shape[-1])
            return made

        voice = _voice(*key, str(request.voice.reference_audio))
        seed_torch(request.seed)
        with patch.object(model.gpt, "generate", counted):
            samples = model.inference(
                request.text, request.language, *voice, enable_text_splitting=True, **settings
            )["wav"]
        capped = any(count >= model.gpt.max_gen_mel_tokens - 2 for count in codes)
        return take("XTTS-v2", samples, model.config.audio.output_sample_rate, capped=capped)

    return each(requests, generate)


def synthesize_coqui(spec, request):
    (audio,) = batch_coqui(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_coqui.batch = batch_coqui
