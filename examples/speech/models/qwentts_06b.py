"""Qwen3-TTS 0.6B CustomVoice: Alibaba's codec language model with nine preset speakers,
0.6B parameters, 10 languages (Chinese, English, Japanese, Korean, German, French, Russian,
Portuguese, Spanish, Italian; no Polish), Apache 2.0. Fixed voices, no cloning:
`voice.parameters["voice"]` names the speaker.

It runs on faster-qwen3-tts, which replays the talker's and the code predictor's decode
steps as CUDA graphs over the same weights; the qwen-tts package needs 14 s per take.

Status: run on CUDA with the speakers `ryan` and `aiden`: 3.8 s per take beside another job
after a 15 s first take, 4.2 GB of GPU memory, 3.9% word error rate on 68 English takes. CUDA
only.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "Qwen/Qwen3-TTS-12Hz-0.6B-CustomVoice"
MODEL_REVISION = "85e237c12c027371202489a0ec509ded67b5e4b5"
WEIGHTS = "model.safetensors"
LANGUAGES = {"en": "English"}
# The code predictor samples with these same values, fixed when its graph is built.
SETTINGS = dict(
    do_sample=True,
    top_k=50,
    top_p=1.0,
    temperature=0.9,
    repetition_penalty=1.05,
    max_new_tokens=2048,
    # The whole text goes in before decoding.
    non_streaming_mode=True,
)
# The 12 Hz speech tokenizer decodes one codec token to 1920 samples at 24 kHz.
TOKEN_SAMPLES = 1920


@cache
def load_qwentts_06b(model_id, revision, checkpoint):
    import torch
    from faster_qwen3_tts import FasterQwen3TTS
    from huggingface_hub import snapshot_download

    model = FasterQwen3TTS.from_pretrained(
        snapshot_download(model_id, revision=revision), device="cuda", dtype=torch.bfloat16
    )
    if checkpoint is not None:
        from safetensors.torch import load_file

        model.model.model.load_state_dict(load_file(checkpoint))
    return model


def batch_qwentts_06b(spec, requests):
    """One audio per request, or the exception that take failed with. The graphs decode one
    take at a time, each from its own seed."""
    model = load_qwentts_06b(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(SETTINGS)
    settings.update(spec.get("inference", {}))

    def generate(request):
        seed_torch(request.seed)
        (wav,), sample_rate = model.generate_custom_voice(
            request.text,
            speaker=request.voice.parameters.get("voice", "ryan"),
            language=LANGUAGES[request.language],
            **settings,
        )
        # A take ends without its stop token at `max_new_tokens`, or when the prompt and
        # the take fill the talker's static cache.
        capped = (
            len(wav) >= (settings["max_new_tokens"] - 1) * TOKEN_SAMPLES
            or int(model.talker_graph.cache_position) >= model.max_seq_len - 2
        )
        # The model returns one zero sample for a take without tokens.
        return take("Qwen3-TTS", wav if len(wav) > 1 else (), sample_rate, capped=capped)

    return each(requests, generate)


def synthesize_qwentts_06b(spec, request):
    (audio,) = batch_qwentts_06b(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_qwentts_06b.batch = batch_qwentts_06b
