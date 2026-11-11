"""Chatterbox Turbo: Resemble AI's 744M token-to-speech model on a GPT-2 T3 with a two-step
decoder, English only (no Polish), MIT, clones the voice of a reference recording (no
transcript used).

Status: written from the published API, not run against weights.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "ResembleAI/chatterbox-turbo"
MODEL_REVISION = "749d1c1a46eb10492095d68fbcf55691ccf137cd"
WEIGHTS = "t3_turbo_v1.safetensors"
FILES = [
    "ve.safetensors",
    WEIGHTS,
    "s3gen_meanflow.safetensors",
    "conds.pt",
    "vocab.json",
    "merges.txt",
    "added_tokens.json",
    "special_tokens_map.json",
    "tokenizer_config.json",
]
# `generate` stops T3 at 1000 speech tokens of 40 ms without saying so.
TOKEN_CAP, TOKEN_S = 1000, 0.04


@cache
def load_chatterbox_turbo(model_id, revision, checkpoint):
    import torch
    from chatterbox.tts_turbo import ChatterboxTurboTTS
    from huggingface_hub import snapshot_download

    device = "cuda" if torch.cuda.is_available() else "cpu"
    path = snapshot_download(model_id, revision=revision, allow_patterns=FILES)
    model = ChatterboxTurboTTS.from_local(path, device)
    loudness = model.norm_loudness
    # numpy 2 multiplies the float32 reference by the float64 gain into float64, which the tokenizer's mel filters refuse.
    model.norm_loudness = lambda wav, *rest, **options: loudness(wav, *rest, **options).astype(wav.dtype)
    if checkpoint is not None:
        from safetensors.torch import load_file

        # `from_local` deletes the unused `tfmr.wte` that the weights file still holds.
        state = load_file(checkpoint)
        model.t3.load_state_dict({key: state[key] for key in state if not key.startswith("tfmr.wte.")})
    return model, model.conds


@cache
def conditionals(model, reference):
    """What the model keeps of one reference recording: `generate` encodes it again at every call."""
    model.prepare_conditionals(reference)
    return model.conds


def batch_chatterbox_turbo(spec, requests):
    """One audio per request, or the exception that take failed with. Chatterbox generates
    one utterance per call, so the takes run in a loop."""
    model, built_in = load_chatterbox_turbo(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(temperature=0.8, top_p=0.95, top_k=1000, repetition_penalty=1.2)
    settings.update(spec.get("inference", {}))

    def generate(request):
        seed_torch(request.seed)
        reference = request.voice.reference_audio
        model.conds = built_in if reference is None else conditionals(model, str(reference))
        wav = model.generate(request.text, **settings)
        samples = wav.squeeze(0).cpu().numpy()
        return take(
            "Chatterbox Turbo",
            samples,
            model.sr,
            capped=len(samples) >= (TOKEN_CAP - 1) * TOKEN_S * model.sr,
        )

    return each(requests, generate)


def synthesize_chatterbox_turbo(spec, request):
    (audio,) = batch_chatterbox_turbo(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_chatterbox_turbo.batch = batch_chatterbox_turbo
