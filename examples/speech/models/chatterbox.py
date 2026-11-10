"""Chatterbox: Resemble AI's 1.2B token-to-speech model with its 23-language T3 (Polish and
English included), MIT, clones the voice of a reference recording (no transcript used).

Status: written from the published API, not run against weights.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "ResembleAI/chatterbox"
MODEL_REVISION = "5bb1f6ee58e50c3b8d408bc82a6d3740c2db6e18"
WEIGHTS = "t3_mtl23ls_v2.safetensors"
FILES = ["ve.pt", WEIGHTS, "s3gen.pt", "grapheme_mtl_merged_expanded_v1.json", "conds.pt", "Cangjie5_TC.json"]
# `generate` stops T3 at 1000 speech tokens of 40 ms without saying so.
TOKEN_CAP, TOKEN_S = 1000, 0.04


@cache
def load_chatterbox(model_id, revision, checkpoint):
    import torch
    from chatterbox.mtl_tts import ChatterboxMultilingualTTS
    from huggingface_hub import snapshot_download

    device = "cuda" if torch.cuda.is_available() else "cpu"
    path = snapshot_download(model_id, revision=revision, allow_patterns=FILES)
    model = ChatterboxMultilingualTTS.from_local(path, device, t3_model=WEIGHTS)
    if checkpoint is not None:
        from safetensors.torch import load_file

        model.t3.load_state_dict(load_file(checkpoint))
    return model


def batch_chatterbox(spec, requests):
    """One audio per request, or the exception that take failed with. Chatterbox generates
    one utterance per call, so the takes run in a loop."""
    model = load_chatterbox(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(exaggeration=0.5, cfg_weight=0.5, temperature=0.8)
    settings.update(spec.get("inference", {}))

    def generate(request):
        seed_torch(request.seed)
        reference = request.voice.reference_audio
        wav = model.generate(
            request.text,
            language_id=request.language,
            audio_prompt_path=None if reference is None else str(reference),
            **settings,
        )
        samples = wav.squeeze(0).cpu().numpy()
        return take(
            "Chatterbox", samples, model.sr, capped=len(samples) >= (TOKEN_CAP - 1) * TOKEN_S * model.sr
        )

    return each(requests, generate)


def synthesize_chatterbox(spec, request):
    (audio,) = batch_chatterbox(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_chatterbox.batch = batch_chatterbox
