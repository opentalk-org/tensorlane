"""Qwen3-TTS 1.7B Base: Alibaba's codec language model, 1.7B parameters, 10 languages
(Chinese, English, Japanese, Korean, German, French, Russian, Portuguese, Spanish, Italian;
no Polish), Apache 2.0. Clones the voice of a reference recording and its transcript.

It runs on faster-qwen3-tts, which replays the talker's and the code predictor's decode
steps as CUDA graphs over the same weights: the page's "Qwen3-TTS 1.7B (CUDA-graph)".

Status: run on CUDA: 2.0 s per take after a 12 s first take, 7 GB of GPU memory, 1.3% word
error rate on the 136 English takes. CUDA only.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "Qwen/Qwen3-TTS-12Hz-1.7B-Base"
MODEL_REVISION = "fd4b254389122332181a7c3db7f27e918eec64e3"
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
    # The whole text goes in before decoding, as in the page's runner.
    non_streaming_mode=True,
)
# The 12 Hz speech tokenizer decodes one codec token to 1920 samples at 24 kHz.
TOKEN_SAMPLES = 1920


@cache
def load_qwentts_17b(model_id, revision, checkpoint):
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


def batch_qwentts_17b(spec, requests):
    """One audio per request, or the exception that take failed with. The graphs decode one
    take at a time, each from its own seed; the model keeps each reference's encoding."""
    model = load_qwentts_17b(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(SETTINGS)
    settings.update(spec.get("inference", {}))

    def generate(request):
        seed_torch(request.seed)
        reference = request.voice.reference_audio
        (wav,), sample_rate = model.generate_voice_clone(
            request.text,
            language=LANGUAGES[request.language],
            ref_audio=None if reference is None else str(reference),
            ref_text=request.voice.reference_text or "",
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


def synthesize_qwentts_17b(spec, request):
    (audio,) = batch_qwentts_17b(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_qwentts_17b.batch = batch_qwentts_17b
