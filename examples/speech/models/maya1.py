"""Maya1: Maya Research's 3B Llama-style model that writes SNAC codec tokens, English, no
Polish, Apache 2.0. It does not clone: a text description designs the voice
(`voice.parameters["description"]`).

Status: written from the published API, not run against weights.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "maya-research/maya1"
MODEL_REVISION = "b1b9b38ca9decbfcfd6c98ea93dd502bfd0f9572"
CODEC_ID = "hubertsiuzdak/snac_24khz"
CODEC_REVISION = "d73ad176a12188fcf4f360ba3bf2c2fbbe8f58ec"
DESCRIPTION = "Realistic male voice in the 30s age with american accent. Normal pitch, warm timbre, conversational pacing."
CODE_START, CODE_END, CODE_MIN, CODE_MAX = 128257, 128258, 128266, 156937
SOH, EOH, SOA, TEXT_EOT = 128259, 128260, 128261, 128009
# The decoder's first frame is its warm-up, which the model card cuts.
FRAME_TOKENS, WARM_UP = 7, 2048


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
    """One audio per request, or the exception that take failed with. The published
    inference generates one prompt per call, and `generate` samples a padded batch from
    one random stream, so the takes run in a loop."""
    import torch

    tokenizer, model, codec = load_maya1(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(
        max_new_tokens=2048, min_new_tokens=28, temperature=0.4, top_p=0.9, repetition_penalty=1.1
    )
    settings.update(spec.get("inference", {}))

    def generate(request):
        seed_torch(request.seed)
        description = request.voice.parameters.get("description", DESCRIPTION)
        prompt = (
            tokenizer.decode([SOH])
            + tokenizer.bos_token
            + f'<description="{description}"> {request.text}'
            + "".join(tokenizer.decode([token]) for token in (TEXT_EOT, EOH, SOA, CODE_START))
        )
        inputs = tokenizer(prompt, return_tensors="pt", add_special_tokens=False).to(model.device)
        with torch.inference_mode():
            output = model.generate(
                **inputs,
                do_sample=True,
                eos_token_id=CODE_END,
                pad_token_id=tokenizer.pad_token_id,
                **settings,
            )
            generated = output[0, inputs["input_ids"].shape[1] :].tolist()
            capped = CODE_END not in generated and len(generated) >= settings["max_new_tokens"]
            levels = _levels(generated, model.device)
            samples = (
                codec.decoder(codec.quantizer.from_codes(levels))[0, 0] if levels[0].numel() else levels[0]
            )
        return take("Maya1", samples[WARM_UP:].float().cpu().numpy(), codec.sampling_rate, capped=capped)

    return each(requests, generate)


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
