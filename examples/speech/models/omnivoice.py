"""OmniVoice: k2-fsa's masked diffusion language model, about 1B parameters (0.6B of them in
`model.safetensors`), for over 600 languages (Polish and English included), Apache 2.0 code and
CC-BY-NC weights. It clones the voice of a reference recording and its transcript; without a
reference it picks a voice.

Status: run on CUDA (float16), Polish and English.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "k2-fsa/OmniVoice"
MODEL_REVISION = "c5fdb5ccb189668d56333f77ba2629f4cd7535f4"
WEIGHTS = "model.safetensors"


@cache
def load_omnivoice(model_id, revision, checkpoint):
    import torch
    from huggingface_hub import snapshot_download
    from omnivoice import OmniVoice

    device = "cuda" if torch.cuda.is_available() else "cpu"
    model = OmniVoice.from_pretrained(
        snapshot_download(model_id, revision=revision),
        device_map=device,
        dtype=torch.float16 if device == "cuda" else torch.float32,
    )
    if checkpoint is not None:
        from safetensors.torch import load_file

        # The audio tokenizer is a submodule that the weights file does not hold.
        model.load_state_dict(model.state_dict() | load_file(checkpoint))
    return model


@cache
def clone_prompt(model, reference_audio, reference_text):
    """The reference's audio tokens, encoded once per recording."""
    return model.create_voice_clone_prompt(ref_audio=reference_audio, ref_text=reference_text)


def batch_omnivoice(spec, requests):
    """One audio per request, or the exception that take failed with. `generate` takes a list
    of texts, but draws every row's noise from one random stream, so the takes run in a loop,
    each from its own seed."""
    from omnivoice import OmniVoiceGenerationConfig

    model = load_omnivoice(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(
        num_step=32, guidance_scale=2.0, t_shift=0.1, position_temperature=5.0, class_temperature=0.0
    )
    settings.update(spec.get("inference", {}))
    config = OmniVoiceGenerationConfig(**settings)

    def generate(request):
        voice = request.voice
        prompt = None
        if voice.reference_audio is not None:
            prompt = clone_prompt(model, str(voice.reference_audio), voice.reference_text)
        seed_torch(request.seed)
        (samples,) = model.generate(
            text=request.text,
            language=request.language,
            voice_clone_prompt=prompt,
            generation_config=config,
        )
        # The length is set from the text before decoding: there is no generation cap to reach.
        return take("OmniVoice", samples, model.sampling_rate)

    return each(requests, generate)


def synthesize_omnivoice(spec, request):
    (audio,) = batch_omnivoice(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_omnivoice.batch = batch_omnivoice
