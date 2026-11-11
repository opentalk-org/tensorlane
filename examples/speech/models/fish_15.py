"""Fish Speech 1.5: Fish Audio's ~500M dual-autoregressive text-to-semantic model with the
Firefly GAN codec at 44.1 kHz, 13 languages (Polish and English included), CC-BY-NC-SA 4.0,
clones the voice of a reference recording and its transcript.

Status: run on CUDA (RTX 5090, bfloat16), Polish and English: 0.7 s per take at 320 tokens a
second once the per-token step is compiled, which takes 200 s in the first take (28 s when
Inductor's cache already holds it); 3.3 GB of GPU memory.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "fishaudio/fish-speech-1.5"
MODEL_REVISION = "275a984d33c33659e39eed41ff5bcd6e67517f4c"
WEIGHTS = "model.pth"
CODEC = "firefly-gan-vq-fsq-8x1024-21hz-generator.pth"


@cache
def load_fish_15(model_id, revision, checkpoint):
    from functools import partial

    import torch
    from huggingface_hub import snapshot_download
    from tools.llama.generate import generate_long, load_model
    from tools.vqgan.inference import load_model as load_codec

    device = "cuda" if torch.cuda.is_available() else "cpu"
    path = snapshot_download(model_id, revision=revision)
    # Upstream's `--compile`: the per-token step runs as one compiled graph.
    model, decode_one_token = load_model(
        path, device, torch.bfloat16 if device == "cuda" else torch.float32, compile=device == "cuda"
    )
    if device == "cuda":
        compiled = decode_one_token

        def decode_one_token(**step):
            # The loop feeds each token to the next step, and a CUDA graph writes its next output over it.
            return compiled(**step).clone()

    if checkpoint is not None:
        model.load_state_dict(torch.load(checkpoint, map_location="cpu", weights_only=True))
    with torch.device(device):
        model.setup_caches(
            max_batch_size=1, max_seq_len=model.config.max_seq_len, dtype=next(model.parameters()).dtype
        )
    codec = load_codec("firefly_gan_vq", f"{path}/{CODEC}", device=device)
    return partial(generate_long, model=model, device=device, decode_one_token=decode_one_token), codec


def batch_fish_15(spec, requests):
    """One audio per request, or the exception that take failed with. Fish Speech generates
    one utterance per call, so the takes run in a loop."""
    generate_long, codec = load_fish_15(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(max_new_tokens=1024, top_p=0.7, repetition_penalty=1.2, temperature=0.7, chunk_length=200)
    settings.update(spec.get("inference", {}))

    def generate(request):
        seed_torch(request.seed)
        reference = request.voice.reference_audio
        prompted = reference is not None
        chunks = [
            response.codes
            for response in generate_long(
                text=request.text,
                prompt_text=[request.voice.reference_text] if prompted else None,
                prompt_tokens=[_reference_codes(codec, str(reference))] if prompted else None,
                **settings,
            )
            if response.action == "sample"
        ]
        # `generate_long` drops one frame of every chunk, so one that ran to `max_new_tokens` holds one less.
        capped = any(0 < settings["max_new_tokens"] - 1 <= codes.shape[1] for codes in chunks)
        return take(
            "Fish Speech 1.5", _decode(codec, chunks), codec.spec_transform.sample_rate, capped=capped
        )

    return each(requests, generate)


def _decode(codec, chunks):
    import torch

    if not chunks:
        return []
    codes = torch.cat(chunks, dim=1)
    with torch.inference_mode():
        lengths = torch.tensor([codes.shape[1]], device=codec.device)
        return codec.decode(indices=codes[None], feature_lengths=lengths)[0].float().cpu().numpy()


@cache
def _reference_codes(codec, path):
    import librosa
    import torch

    samples, _ = librosa.load(path, sr=codec.spec_transform.sample_rate)
    audio = torch.from_numpy(samples).to(codec.device)[None, None, :]
    with torch.inference_mode():
        return codec.encode(audio, torch.tensor([audio.shape[2]], device=codec.device))[0][0]


def synthesize_fish_15(spec, request):
    (audio,) = batch_fish_15(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_fish_15.batch = batch_fish_15
