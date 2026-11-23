"""Maya1: Maya Research's 3B Llama-style model that writes SNAC codec tokens, English, no
Polish, Apache 2.0. It does not clone: a text description designs the voice
(`voice.parameters["voice"]`).

Status: run on CUDA (RTX 5090, bfloat16) in batches of 16: 33 ms per token step beside other jobs
after a first call that compiles for about 40 s, 12.5 GB of GPU memory, 1% to 4% word error rate.
The 500-character text needs more than the 2048 tokens (24 s) of the model card's example.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import take

MODEL_ID = "maya-research/maya1"
MODEL_REVISION = "b1b9b38ca9decbfcfd6c98ea93dd502bfd0f9572"
CODEC_ID = "hubertsiuzdak/snac_24khz"
CODEC_REVISION = "d73ad176a12188fcf4f360ba3bf2c2fbbe8f58ec"
DESCRIPTION = "Realistic male voice in the 30s age with american accent. Normal pitch, warm timbre, conversational pacing."
CODE_START, CODE_END, CODE_MIN, CODE_MAX = 128257, 128258, 128266, 156937
SOH, EOH, SOA, TEXT_EOT = 128259, 128260, 128261, 128009
# The decoder's first frame is its warm-up, which the model card cuts.
FRAME_TOKENS, WARM_UP = 7, 2048
# Takes generated together.
ROWS = 16


@cache
def load_maya1(model_id, revision, checkpoint):
    import torch
    from huggingface_hub import snapshot_download
    from snac import SNAC
    from transformers import AutoModelForCausalLM, AutoTokenizer

    device = "cuda" if torch.cuda.is_available() else "cpu"
    path = snapshot_download(model_id, revision=revision)
    model = AutoModelForCausalLM.from_pretrained(path, torch_dtype=torch.bfloat16)
    if checkpoint is not None:
        from safetensors.torch import load_file

        model.load_state_dict(load_file(checkpoint))
    codec = SNAC.from_pretrained(CODEC_ID, revision=CODEC_REVISION)
    return AutoTokenizer.from_pretrained(path), model.to(device).eval(), codec.to(device).eval()


def batch_maya1(spec, requests):
    """One audio per request, or the exception that take failed with. Up to `ROWS` takes
    generate as one left-padded batch, each take sampling from its own seed's stream. A
    batch that fails runs its takes one by one."""
    tokenizer, model, codec = load_maya1(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(
        max_new_tokens=2048, min_new_tokens=28, temperature=0.4, top_p=0.9, repetition_penalty=1.1
    )
    settings.update(spec.get("inference", {}))
    requests = list(requests)
    outputs = [None] * len(requests)
    # Texts of similar length generate together: a group stops when its longest take does.
    order = sorted(range(len(requests)), key=lambda at: len(requests[at].text))
    for group in (order[at : at + ROWS] for at in range(0, len(order), ROWS)):
        takes = _takes(tokenizer, model, codec, [requests[at] for at in group], settings)
        for at, output in zip(group, takes, strict=True):
            outputs[at] = output
    return outputs


def _takes(tokenizer, model, codec, requests, settings):
    try:
        return _generate(tokenizer, model, codec, requests, settings)
    except Exception as error:
        # A failure of the device is raised: every later call in this process fails too.
        if "cuda" in str(error).lower():
            raise
        if len(requests) == 1:
            return [error]
        return [_takes(tokenizer, model, codec, [request], settings)[0] for request in requests]


def _generate(tokenizer, model, codec, requests, settings):
    from unittest.mock import patch

    import torch

    frame = "".join(tokenizer.decode([token]) for token in (TEXT_EOT, EOH, SOA, CODE_START))
    prompts = [
        tokenizer(
            tokenizer.decode([SOH])
            + tokenizer.bos_token
            + f'<description="{request.voice.parameters.get("voice", DESCRIPTION)}"> {request.text}'
            + frame,
            add_special_tokens=False,
        )["input_ids"]
        for request in requests
    ]
    width = max(len(prompt) for prompt in prompts)
    # The padding is a token every prompt holds: the repetition penalty sees a take's own tokens.
    ids = [[TEXT_EOT] * (width - len(prompt)) + prompt for prompt in prompts]
    mask = [[0] * (width - len(prompt)) + [1] * len(prompt) for prompt in prompts]
    sampler = _sampler([request.seed for request in requests], settings["max_new_tokens"], model.device)
    with torch.inference_mode(), patch.object(torch, "multinomial", sampler):
        output = model.generate(
            input_ids=torch.tensor(ids, device=model.device),
            attention_mask=torch.tensor(mask, device=model.device),
            do_sample=True,
            eos_token_id=CODE_END,
            pad_token_id=tokenizer.pad_token_id,
            # The default cache copies every layer's keys and values at each token: 64 ms a step
            # for 16 takes, 33 ms with this one.
            cache_implementation="static",
            **settings,
        )
        outputs = []
        for generated in output[:, width:].tolist():
            capped = CODE_END not in generated and len(generated) >= settings["max_new_tokens"]
            levels = _levels(generated, model.device)
            samples = (
                codec.decoder(codec.quantizer.from_codes(levels))[0, 0] if levels[0].numel() else levels[0]
            )
            outputs.append(
                take("Maya1", samples[WARM_UP:].float().cpu().numpy(), codec.sampling_rate, capped=capped)
            )
    return outputs


def _sampler(seeds, steps, device):
    """`torch.multinomial` for a batch whose rows each draw from their own stream: a take's
    draws do not depend on its batch."""
    import torch

    uniform = torch.stack(
        [
            torch.rand(
                steps, dtype=torch.float64, device=device, generator=torch.Generator(device).manual_seed(seed)
            )
            for seed in seeds
        ]
    )
    step = iter(range(steps))

    def multinomial(probabilities, num_samples):
        cumulative = probabilities.double().cumsum(dim=-1)
        target = uniform[:, next(step), None] * cumulative[:, -1:]
        return torch.searchsorted(cumulative, target, right=True).clamp(max=probabilities.shape[-1] - 1)

    return multinomial


def _levels(generated, device):
    """SNAC's three code levels (1, 2 and 4 codes per frame) from the 7 tokens the model
    writes per frame, up to its end-of-speech token."""
    import torch

    if CODE_END in generated:
        generated = generated[: generated.index(CODE_END)]
    codes = [token for token in generated if CODE_MIN <= token <= CODE_MAX]
    frames = torch.tensor(codes[: len(codes) // FRAME_TOKENS * FRAME_TOKENS], dtype=torch.long, device=device)
    frames = (frames.reshape(-1, FRAME_TOKENS) - CODE_MIN) % 4096
    return [frames[:, slots].reshape(1, -1) for slots in ([0], [1, 4], [2, 3, 5, 6])]


def synthesize_maya1(spec, request):
    (audio,) = batch_maya1(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_maya1.batch = batch_maya1
