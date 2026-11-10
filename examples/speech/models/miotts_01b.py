"""MioTTS 0.1B: Aratako's 0.1B Falcon-H1 language model that writes MioCodec tokens, English
and Japanese, no Polish, Falcon-LLM licence. It clones the voice of a reference recording
(no transcript used). The published server asks an OpenAI-compatible backend for the
tokens; this adapter generates them from the same weights with transformers.

Status: written from the published API, not run against weights.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "Aratako/MioTTS-0.1B"
MODEL_REVISION = "128d692707de5f34133aeaaf5b3fdfa520f10d6d"
WEIGHTS = "model.safetensors"
CODEC_ID = "Aratako/MioCodec-25Hz-44.1kHz-v2"
CODEC_REVISION = "67faba34153fe74e6665991c432a7327e23c5c1c"
REFERENCE_S = 20


@cache
def load_miotts_01b(model_id, revision, checkpoint):
    import torch
    from huggingface_hub import snapshot_download
    from miocodec import MioCodecModel
    from transformers import AutoModelForCausalLM, AutoTokenizer

    device = "cuda" if torch.cuda.is_available() else "cpu"
    path = snapshot_download(model_id, revision=revision, ignore_patterns=["samples/*"])
    model = AutoModelForCausalLM.from_pretrained(path)
    if checkpoint is not None:
        from safetensors.torch import load_file

        model.load_state_dict(load_file(checkpoint))
    codec = MioCodecModel.from_pretrained(CODEC_ID, revision=CODEC_REVISION)
    return AutoTokenizer.from_pretrained(path), model.to(device).eval(), codec.to(device).eval()


def batch_miotts_01b(spec, requests):
    """One audio per request, or the exception that take failed with. `generate` samples a
    padded batch from one random stream, so the takes run in a loop."""
    import re

    import numpy as np
    import torch

    tokenizer, model, codec = load_miotts_01b(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(temperature=0.8, top_p=1.0, max_new_tokens=700, repetition_penalty=1.0)
    settings.update(spec.get("inference", {}))

    def generate(request):
        seed_torch(request.seed)
        messages = [{"role": "user", "content": request.text.strip()}]
        prompt = tokenizer.apply_chat_template(messages, add_generation_prompt=True, return_tensors="pt")
        with torch.inference_mode():
            output = model.generate(prompt.to(model.device), do_sample=True, **settings)
            generated = output[0, prompt.shape[1] :]
            ends = np.atleast_1d(model.generation_config.eos_token_id)
            capped = len(generated) >= settings["max_new_tokens"] and generated[-1].item() not in ends
            tokens = [int(token) for token in re.findall(r"<\|s_(\d+)\|>", tokenizer.decode(generated))]
            if capped or not tokens:
                return take("MioTTS", [], codec.config.sample_rate, capped=capped)
            samples = codec.decode(
                global_embedding=_voice(codec, str(request.voice.reference_audio)),
                content_token_indices=torch.tensor(tokens, dtype=torch.long, device=model.device),
            )
        return take("MioTTS", samples.float().cpu().numpy(), codec.config.sample_rate)

    return each(requests, generate)


@cache
def _voice(codec, path):
    """The speaker embedding of a reference recording, from its first 20 s as the server takes them."""
    import torch
    from miocodec import load_audio

    sample_rate = codec.config.sample_rate
    waveform = load_audio(path, sample_rate=sample_rate)[: REFERENCE_S * sample_rate]
    device = next(codec.parameters()).device
    with torch.inference_mode():
        return codec.encode(waveform.to(device), return_content=False, return_global=True).global_embedding


def synthesize_miotts_01b(spec, request):
    (audio,) = batch_miotts_01b(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_miotts_01b.batch = batch_miotts_01b
