"""LongCat-AudioDiT 1B: Meituan's 1.42B flow-matching transformer over waveform latents, with
a UMT5 text encoder, Chinese and English, no Polish, MIT. It clones the voice of a reference
recording whose transcript it reads before the text; without one it speaks in a voice of its own.

Status: run on CUDA, English. A take and its reference share 30 s: beside the benchmark's
references (about 14 s) its 250 and 500 character texts are takes at the cap.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.sources import checkout
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "meituan-longcat/LongCat-AudioDiT-1B"
MODEL_REVISION = "4f4c19434f2e3b991998d0ead6ab2cd056d947b7"
WEIGHTS = "model.safetensors"
CODE_ID = "meituan-longcat/LongCat-AudioDiT"
CODE_REVISION = "183bddedf1fd106431f0a36cf45f7be2d9b6d751"
TOKENIZER_REVISION = "0de9394d54f8975e71838d309de1cb496c894ab9"


@cache
def load_longcat_1b(model_id, revision, checkpoint):
    """The model, its tokenizer and the repository's `utils` module. The inference code is
    a directory of scripts, not a package: it is fetched at its commit."""
    import sys

    import torch
    from huggingface_hub import snapshot_download
    from transformers import AutoTokenizer

    sys.path.insert(0, checkout(CODE_ID, CODE_REVISION))
    import utils
    from audiodit import AudioDiTModel

    device = "cuda" if torch.cuda.is_available() else "cpu"
    model = AudioDiTModel.from_pretrained(snapshot_download(model_id, revision=revision))
    if checkpoint is not None:
        from safetensors.torch import load_file

        model.load_state_dict(load_file(checkpoint))
    model.to(device).eval().vae.to_half()
    return (
        model,
        AutoTokenizer.from_pretrained(model.config.text_encoder_model, revision=TOKENIZER_REVISION),
        utils,
    )


@cache
def reference_prompt(model, utils, reference_audio):
    """A reference recording at the model's rate and its length in latent frames."""
    import torch

    prompt = utils.load_audio(reference_audio, model.config.sampling_rate).unsqueeze(0)
    with torch.no_grad():
        return prompt, model.encode_prompt_audio(prompt)[1]


def batch_longcat_1b(spec, requests):
    """One audio per request, or the exception that take failed with. The model takes one
    length and one reference for a whole batch, so the takes run in a loop. A text whose
    estimated length passes the model's longest waveform is a take at the cap."""
    import numpy as np

    model, tokenizer, utils = load_longcat_1b(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(steps=16, cfg_strength=4.0, guidance_method="cfg")
    settings.update(spec.get("inference", {}))
    config = model.config
    rate, hop = config.sampling_rate, config.latent_hop

    def generate(request):
        text = full_text = utils.normalize_text(request.text)
        seconds = utils.approx_duration_from_text(text, max_duration=float("inf"))
        prompt, prompt_frames = None, 0
        if request.voice.reference_audio is not None:
            prompt, prompt_frames = reference_prompt(model, utils, str(request.voice.reference_audio))
            prompt_text = utils.normalize_text(request.voice.reference_text)
            full_text = f"{prompt_text} {text}"
            estimate = utils.approx_duration_from_text(prompt_text, max_duration=config.max_wav_duration)
            seconds *= np.clip(prompt_frames * hop / rate / estimate, 1.0, 1.5)
        frames = int(seconds * rate // hop) + prompt_frames
        if frames > int(config.max_wav_duration * rate // hop):
            return take("LongCat-AudioDiT", [], rate, capped=True)
        inputs = tokenizer([full_text], padding="longest", return_tensors="pt")
        seed_torch(request.seed)
        output = model(
            input_ids=inputs.input_ids,
            attention_mask=inputs.attention_mask,
            prompt_audio=prompt,
            duration=frames,
            **settings,
        )
        return take("LongCat-AudioDiT", output.waveform.squeeze().cpu().numpy(), rate)

    return each(requests, generate)


def synthesize_longcat_1b(spec, request):
    (audio,) = batch_longcat_1b(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_longcat_1b.batch = batch_longcat_1b
