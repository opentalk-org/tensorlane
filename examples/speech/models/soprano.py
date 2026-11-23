"""Soprano 1.1 80M: an 80M language model over the hidden states of a Vocos decoder, 32 kHz,
English only (no Polish), Apache 2.0. It has one fixed voice and does not clone: a request's
voice is ignored.

Status: run on CUDA (RTX 5090): 1.4 s per take after a 12 s first call, 1.2 GB of GPU memory,
0% word error rate on its 34 built-in takes. `infer` samples at its default temperature of 0.0
(0.001 in the backend), so the two seeds of a text differ little or not at all.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "ekwek/Soprano-1.1-80M"
MODEL_REVISION = "27b5a5f5f541a1db3a51d6fd1b0fc7147b92cd01"
WEIGHTS = "model.safetensors"
SAMPLE_RATE = 32000


@cache
def load_soprano(model_id, revision, checkpoint):
    import torch
    from huggingface_hub import snapshot_download
    from soprano import SopranoTTS

    device = "cuda" if torch.cuda.is_available() else "cpu"
    path = snapshot_download(model_id, revision=revision)
    model = SopranoTTS(backend="transformers", device=device, model_path=path)
    if checkpoint is not None:
        from safetensors.torch import load_file

        model.pipeline.model.load_state_dict(load_file(checkpoint))
    return keep_sentences(model)


def keep_sentences(model):
    """`infer` only prints that a sentence stopped at the backend's 512 tokens: keep the
    backend's answers of the last call, each with its `finish_reason`, in `model.sentences`."""
    infer = model.pipeline.infer

    def kept(prompts, **sampling):
        model.sentences = infer(prompts, **sampling)
        return model.sentences

    model.pipeline.infer = kept
    return model


def batch_soprano(spec, requests):
    """One audio per request, or the exception that take failed with. `infer_batch` samples
    every text from one generator, so the takes run in a loop, each with its own seed."""
    model = load_soprano(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(top_p=0.95, temperature=0.0, repetition_penalty=1.2)
    settings.update(spec.get("inference", {}))

    def generate(request):
        seed_torch(request.seed)
        samples = model.infer(request.text, **settings).numpy()
        capped = any(sentence["finish_reason"] != "stop" for sentence in model.sentences)
        return take("Soprano", samples, SAMPLE_RATE, capped=capped)

    return each(requests, generate)


def synthesize_soprano(spec, request):
    (audio,) = batch_soprano(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_soprano.batch = batch_soprano
