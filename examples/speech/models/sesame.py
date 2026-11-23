"""Sesame CSM-1B: a 1B conversational speech model (Llama backbone and depth decoder over Mimi
codes), English only (no Polish), Apache 2.0. It clones a voice from a reference recording and
its transcript, given as the previous turn of the same speaker.

Status: written from the published API, not run against weights; the repository is gated, so
its generation defaults were not read.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "sesame/csm-1b"
MODEL_REVISION = "c92a71e1c419772e25be7dc14d952c2521a740ab"
SAMPLE_RATE = 24000


@cache
def load_sesame(model_id, revision, checkpoint):
    import torch
    from transformers import AutoProcessor, CsmForConditionalGeneration

    device = "cuda" if torch.cuda.is_available() else "cpu"
    processor = AutoProcessor.from_pretrained(model_id, revision=revision)
    model = CsmForConditionalGeneration.from_pretrained(
        model_id, revision=revision, device_map=device, dtype=torch.float32
    )
    if checkpoint is not None:
        from safetensors.torch import load_file

        model.load_state_dict(load_file(checkpoint))
    return processor, model


def batch_sesame(spec, requests):
    """One audio per request, or the exception that take failed with. CSM's batched `generate`
    samples every row from one generator, so the takes run in a loop, each with its own seed."""
    processor, model = load_sesame(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(spec.get("inference", {}))

    def generate(request):
        seed_torch(request.seed)
        voice, turns = request.voice, []
        if voice.reference_audio is not None:
            turns.append(
                {
                    "role": "0",
                    "content": [
                        {"type": "text", "text": voice.reference_text},
                        {"type": "audio", "path": str(voice.reference_audio)},
                    ],
                }
            )
        turns.append({"role": "0", "content": [{"type": "text", "text": request.text}]})
        inputs = processor.apply_chat_template(turns, tokenize=True, return_dict=True).to(model.device)
        output = model.generate(**inputs, output_audio=True, return_dict_in_generate=True, **settings)
        # Generation stops at a frame whose codes but the last are all the end code, or at max_new_tokens.
        ended = (output.sequences[0][:, :-1] == model.config.codebook_eos_token_id).all(-1).any()
        return take("Sesame CSM", output.audio[0].float().cpu().numpy(), SAMPLE_RATE, capped=not ended)

    return each(requests, generate)


def synthesize_sesame(spec, request):
    (audio,) = batch_sesame(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_sesame.batch = batch_sesame
