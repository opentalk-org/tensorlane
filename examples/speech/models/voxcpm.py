"""VoxCPM2: OpenBMB's 2B tokenizer-free diffusion-autoregressive model, 30 languages (Polish
and English included, no language tag), Apache 2.0. It clones the voice of a reference
recording, and continues from it when the reference has a transcript.

Status: run against the weights on CUDA (bfloat16, compiled steps). A 160 ms patch of audio
takes 37 ms with the GPU to itself, 1.8 s for a take of average length, and up to 78 ms while
other jobs use the GPU: 3.0 s per take in a smoke run of 24. The first take waits 150 s, or
37 s with a warm compile cache. Word error rate 0% on 9 English takes and 4% on 15 Polish ones.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "openbmb/VoxCPM2"
MODEL_REVISION = "7936080b41163874f38610f46f438e2c0757f9fd"
WEIGHTS = "model.safetensors"


@cache
def load_voxcpm(model_id, revision, checkpoint):
    import torch
    from huggingface_hub import snapshot_download
    from voxcpm import VoxCPM

    path = snapshot_download(model_id, revision=revision)
    device = "cuda" if torch.cuda.is_available() else "cpu"
    model = VoxCPM.from_pretrained(path, load_denoiser=False, device=device)
    if checkpoint is not None:
        from safetensors.torch import load_file

        # As `from_local` loads the published file, which holds neither the audio VAE nor LoRA weights.
        model.tts_model.load_state_dict(load_file(checkpoint), strict=False)
    return model


def batch_voxcpm(spec, requests):
    """One audio per request, or the exception that take failed with. VoxCPM generates one
    text per call, so the takes run in a loop."""
    import re

    model = load_voxcpm(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(cfg_value=2.0, inference_timesteps=10, max_len=4096, retry_badcase_ratio_threshold=6.0)
    settings.update(spec.get("inference", {}))
    core = model.tts_model

    def generate(request):
        seed_torch(request.seed)
        reference = None if request.voice.reference_audio is None else str(request.voice.reference_audio)
        prompted = reference is not None and request.voice.reference_text is not None
        samples = model.generate(
            text=request.text,
            reference_wav_path=reference,
            prompt_wav_path=reference if prompted else None,
            prompt_text=request.voice.reference_text if prompted else None,
            **settings,
        )
        # A take stops at this many patches, however many `max_len` allows, and is returned after its retries.
        tokens = len(core.text_tokenizer(re.sub(r"\s+", " ", request.text)))
        cap = min(int(tokens * settings["retry_badcase_ratio_threshold"] + 10), settings["max_len"])
        patches = len(samples) // (core.patch_size * core._decode_chunk_size)
        return take("VoxCPM2", samples, core.sample_rate, capped=patches >= cap)

    return each(requests, generate)


def synthesize_voxcpm(spec, request):
    (audio,) = batch_voxcpm(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_voxcpm.batch = batch_voxcpm
