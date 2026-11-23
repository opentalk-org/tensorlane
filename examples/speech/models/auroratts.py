"""AuroraTTS-100K: a 95.6K-parameter non-autoregressive model that drives a harmonic and
noise DSP synthesizer at 22.05 kHz. English only (no Polish), Apache 2.0. It has one fixed
voice (LJSpeech) and does not clone: a request's reference is not used.

Status: run on CUDA (RTX 5090): under 0.1 s per take after a first call of 8 s to 19 s, 2.4 GB of
GPU memory, 1.2% word error rate on its 34 built-in takes. Its frontend downloads NLTK data to
`~/nltk_data` at first use.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "AuroraAI-Research/AuroraTTS-100K"
MODEL_REVISION = "27a71f00bfd7e3b9d4795a2ffc524d597289b07c"
WEIGHTS = "model.safetensors"
FILES = [WEIGHTS, "config.json", "configuration_auroratts.py", "modeling_auroratts.py"]


@cache
def load_auroratts(model_id, revision, checkpoint):
    import torch
    from huggingface_hub import snapshot_download
    from transformers import AutoModel

    device = "cuda" if torch.cuda.is_available() else "cpu"
    path = snapshot_download(model_id, revision=revision, allow_patterns=FILES)
    model = AutoModel.from_pretrained(path, trust_remote_code=True).eval().to(device)
    if checkpoint is not None:
        from safetensors.torch import load_file

        model.load_state_dict(load_file(checkpoint))
    return model


def batch_auroratts(spec, requests):
    """One audio per request, or the exception that take failed with. The model takes one
    utterance per call, so the takes run in a loop. It predicts every duration in one
    pass: there is no generation cap to reach."""
    model = load_auroratts(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(speed=1.0, pitch_shift=0.0)
    settings.update(spec.get("inference", {}))

    def generate(request):
        seed_torch(request.seed)
        samples, sample_rate = model.synthesize(request.text, **settings)
        return take("AuroraTTS", samples, sample_rate)

    return each(requests, generate)


def synthesize_auroratts(spec, request):
    (audio,) = batch_auroratts(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_auroratts.batch = batch_auroratts
