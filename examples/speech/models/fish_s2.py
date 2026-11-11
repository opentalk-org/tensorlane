"""Fish Speech S2-Pro: Fish Audio's 4B dual-autoregressive model with a DAC codec at 44.1 kHz,
80+ languages (Polish and English included), research licence (non-commercial),
clones the voice of a reference recording and its transcript.

Status: run on CUDA with upstream's compiled decode step: 71 tokens per second on an RTX 5090
(9 without it), after a compile of about 6 minutes in each worker process. Peak memory 21 GB.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "fishaudio/s2-pro"
MODEL_REVISION = "1de9996b6be38b745688de084d87a5633f714e4e"


@cache
def load_fish_s2(model_id, revision, checkpoint):
    from functools import partial
    from pathlib import Path
    from types import SimpleNamespace

    import torch
    from fish_speech.models.text2semantic.inference import (
        decode_to_audio,
        encode_audio,
        generate_long,
        init_model,
        load_codec_model,
    )
    from huggingface_hub import snapshot_download

    device = "cuda" if torch.cuda.is_available() else "cpu"
    precision = torch.bfloat16 if device == "cuda" else torch.float32
    path = Path(snapshot_download(model_id, revision=revision))
    # Upstream's `--compile`: the per-token step runs as one compiled graph.
    model, decode_one_token = init_model(path, device, precision, compile=device == "cuda")
    if checkpoint is not None:
        from safetensors.torch import load_file

        model.load_state_dict(load_file(checkpoint))
    codec = load_codec_model(path / "codec.pth", device, precision)
    return SimpleNamespace(
        generate=partial(generate_long, model=model, device=device, decode_one_token=decode_one_token),
        encode=partial(encode_audio, codec=codec, device=device),
        decode=partial(decode_to_audio, codec=codec),
        sample_rate=codec.sample_rate,
    )


def batch_fish_s2(spec, requests):
    """One audio per request, or the exception that take failed with. S2-Pro's `num_samples`
    repeats one prompt, so takes of different texts run in a loop."""
    import torch

    model = load_fish_s2(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(max_new_tokens=1024, top_p=0.7, top_k=30, temperature=0.7, chunk_length=200)
    settings.update(spec.get("inference", {}))

    def generate(request):
        seed_torch(request.seed)
        reference = request.voice.reference_audio
        prompted = reference is not None
        chunks = [
            response.codes
            for response in model.generate(
                text=request.text,
                prompt_text=[request.voice.reference_text] if prompted else None,
                prompt_tokens=[_reference_codes(model.encode, str(reference))] if prompted else None,
                **settings,
            )
            if response.action == "sample"
        ]
        capped = any(0 < settings["max_new_tokens"] <= codes.shape[1] for codes in chunks)
        samples = model.decode(torch.cat(chunks, dim=1)).float().cpu().numpy() if chunks else []
        return take("Fish Speech S2-Pro", samples, model.sample_rate, capped=capped)

    return each(requests, generate)


@cache
def _reference_codes(encode, path):
    return encode(path).cpu()


def synthesize_fish_s2(spec, request):
    (audio,) = batch_fish_s2(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_fish_s2.batch = batch_fish_s2
