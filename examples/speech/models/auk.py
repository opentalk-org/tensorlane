"""AuK: Tencent's 1.53B flow-matching model for speech generation and editing, instructed
through a frozen Qwen2.5-Omni-3B encoder, 24 kHz. Its cards name Chinese and English only:
no Polish. MIT code and weights, Qwen Research (non-commercial) encoder. It clones the
voice of a reference recording; the transcript only sets the length of the take.

Status: run on CUDA: 3.9 s per take beside another model on the GPU after a 39 s first take,
16 GB of GPU memory; 0% word error rate on 24 English takes.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "tencent/AuK"
MODEL_REVISION = "790742b71a4430120daf2b2099192abae449eb9f"
WEIGHTS = "auk_base.safetensors"
TEXT_ENCODER_ID = "Qwen/Qwen2.5-Omni-3B"
TEXT_ENCODER_REVISION = "f75b40e3da2003cdd6e1829b1f420ca70797c34e"


@cache
def load_auk(model_id, revision, checkpoint):
    from pathlib import Path

    import torch
    from auk.infer.infer_auk import AukInfer
    from huggingface_hub import snapshot_download

    device = "cuda" if torch.cuda.is_available() else "cpu"
    path = Path(
        snapshot_download(model_id, revision=revision, allow_patterns=["config.yaml", "*.safetensors"])
    )
    (weights,) = path.glob("auk_*.safetensors")
    engine = AukInfer(
        str(path / "config.yaml"),
        str(weights),
        device=device,
        qwen_path=snapshot_download(TEXT_ENCODER_ID, revision=TEXT_ENCODER_REVISION),
    )
    if checkpoint is not None:
        from safetensors.torch import load_file

        # Like the published file, a checkpoint holds no text encoder weights.
        engine.model.load_state_dict(load_file(checkpoint), strict=False)
    # The engine runs under bfloat16 autocast, which casts the float32 weights of the linear
    # layers on every take and holds both copies (3 GB more). Stored cast, the takes are the same.
    # Cast on the GPU, both copies exist at once and the freed one stays reserved in pieces.
    transformer = engine.model.transformer.to("cpu")
    for module in transformer.modules():
        if isinstance(module, torch.nn.Linear):
            module.to(torch.bfloat16)
    if device == "cuda":
        torch.cuda.empty_cache()
    transformer.to(device)
    return engine


def batch_auk(spec, requests):
    """One audio per request, or the exception that take failed with. AuK generates one
    utterance per call, so the takes run in a loop. The caller gives the length (the
    reference's seconds per byte of transcript, times the text): there is no cap to reach."""
    import soundfile
    import torch

    engine = load_auk(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(nfe=32, cfg_strength=2.0, sway_sampling_coef=-1.0)
    settings.update(spec.get("inference", {}))

    def generate(request):
        # `seed=` fixes the flow's noise only; the reference's latent is drawn from the global stream.
        seed_torch(request.seed)
        reference = str(request.voice.reference_audio)
        content = [
            {"type": "text", "text": f"Say the following with the same voice: '{request.text}'"},
            {"type": "audio", "audio": reference},
        ]
        # The engine reads a path through torchaudio, which picks its reader by the file's
        # suffix; a reference has none.
        samples, rate = soundfile.read(reference, dtype="float32", always_2d=True)
        # The length `get_gen_duration` gives: the reference's seconds per byte of transcript.
        spoken, written = request.text.encode(), request.voice.reference_text.encode()
        audio, sample_rate = engine.generate(
            [{"role": "user", "content": content}],
            audio=(torch.from_numpy(samples.T.copy()), rate),
            gen_seconds=len(samples) / rate * len(spoken) / max(1, len(written)),
            seed=request.seed,
            **settings,
        )
        return take("AuK", audio.numpy(), sample_rate)

    return each(requests, generate)


def synthesize_auk(spec, request):
    (audio,) = batch_auk(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_auk.batch = batch_auk
