"""MioTTS 0.1B: Aratako's 0.1B Falcon-H1 language model that writes MioCodec tokens, English
and Japanese, no Polish, Falcon-LLM licence. It clones the voice of a reference recording
(no transcript used). The published server asks an OpenAI-compatible backend for the
tokens; this adapter generates them from the same weights with transformers.

Status: run on CUDA (RTX 5090), English: 24 takes in batches of 16 in 50 s, 5.4 GB of GPU
memory, 0% to 3% word error rate on sentences. A take ends at 700 tokens (28 s).
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, take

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
    """One audio per request, or the exception that take failed with. The language model
    writes the tokens of all takes as one padded batch, each take sampling from its own
    seed; the codec then decodes one take at a time."""
    import torch

    tokenizer, model, codec = load_miotts_01b(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(temperature=0.8, top_p=1.0, max_new_tokens=700, repetition_penalty=1.0)
    settings.update(spec.get("inference", {}))
    if not requests:
        return []
    speech = _speech_tokens(
        tokenizer, model, [request.text.strip() for request in requests], [r.seed for r in requests], settings
    )

    def decode(pair):
        request, tokens = pair
        if not tokens:
            return take("MioTTS", [], codec.config.sample_rate, capped=tokens is None)
        with torch.inference_mode():
            samples = codec.decode(
                global_embedding=_voice(codec, str(request.voice.reference_audio)),
                content_token_indices=torch.tensor(tokens, dtype=torch.long, device=model.device),
            )
        return take("MioTTS", samples.float().cpu().numpy(), codec.config.sample_rate)

    return each(zip(requests, speech, strict=True), decode)


def _speech_tokens(tokenizer, model, texts, seeds, settings):
    """The MioCodec tokens of each text, or None for a take that reached the cap. `generate`
    samples a padded batch from one random stream: here each take draws with the uniform
    numbers of its own seed, whatever batch it is in."""
    import re
    from unittest.mock import patch

    import numpy as np
    import torch

    prompts = [
        tokenizer.apply_chat_template(
            [{"role": "user", "content": text}], add_generation_prompt=True, return_tensors="pt"
        )[0]
        for text in texts
    ]
    ends = np.atleast_1d(model.generation_config.eos_token_id).tolist()
    width, steps = max(len(prompt) for prompt in prompts), settings["max_new_tokens"]
    padded = torch.full((len(prompts), width), ends[0], dtype=torch.long)
    mask = torch.zeros_like(padded)
    for row, prompt in enumerate(prompts):
        padded[row, width - len(prompt) :] = prompt
        mask[row, width - len(prompt) :] = 1
    uniform = torch.stack(
        [
            torch.rand(steps, dtype=torch.float64, generator=torch.Generator().manual_seed(seed))
            for seed in seeds
        ]
    ).to(model.device)
    step = iter(range(steps))

    def multinomial(probabilities, num_samples):
        cumulative = probabilities.double().cumsum(dim=-1)
        target = uniform[:, next(step), None] * cumulative[:, -1:]
        return torch.searchsorted(cumulative, target, right=True).clamp(max=probabilities.shape[-1] - 1)

    with torch.inference_mode(), patch.object(torch, "multinomial", multinomial):
        output = model.generate(
            padded.to(model.device),
            attention_mask=mask.to(model.device),
            do_sample=True,
            pad_token_id=ends[0],
            **settings,
        )
    speech = []
    for row in output[:, width:].tolist():
        end = next((at for at, token in enumerate(row) if token in ends), None)
        # A row without an end token ran to `max_new_tokens`.
        speech.append(
            None
            if end is None
            else [int(token) for token in re.findall(r"<\|s_(\d+)\|>", tokenizer.decode(row[:end]))]
        )
    return speech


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
