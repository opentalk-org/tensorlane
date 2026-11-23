"""MiraTTS: Yatharth Sharma's 0.5B language model that writes BiCodec tokens, served by
lmdeploy's TurboMind and upsampled to 48 kHz, English (the model card adds Chinese), no
Polish. The code is MIT, the weights CC BY-NC-SA 4.0 on their model card. It clones the
voice of a reference recording (no transcript used) and needs a GPU.

Status: run against the weights on CUDA (an RTX 5090), English: 1.4 s per take after a 21 s
first take, 5% word error rate on 32 takes; a text of one to three words often gains a
word. A take stops at 1024 tokens, 20 s: the 500 character text reaches that cap. The
codec's ONNX sessions run on the CPU, because the locked onnxruntime-gpu needs CUDA 13.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, take

MODEL_ID = "YatharthS/MiraTTS"
MODEL_REVISION = "ff750bd74e7b2a2d9313873d583df34a91ed7d8a"
WEIGHTS = "model.safetensors"
SAMPLE_RATE = 48000


@cache
def load_miratts(model_id, revision, checkpoint):
    """The model and lmdeploy's `GenerationConfig` class."""
    import ncodec.codec
    from huggingface_hub import snapshot_download
    from lmdeploy import GenerationConfig
    from mira.model import MiraTTS

    path = snapshot_download(model_id, revision=revision)
    # `TTSCodec` downloads its decoders from this repository, unpinned.
    ncodec.codec.snapshot_download = lambda _: path
    return MiraTTS(path if checkpoint is None else _with_weights(path, checkpoint)), GenerationConfig


def _with_weights(path, checkpoint):
    """The model directory, as links, with the checkpoint as its weights file: TurboMind loads a directory."""
    import os
    import tempfile

    directory = tempfile.mkdtemp()
    for name in os.listdir(path):
        os.symlink(checkpoint if name == WEIGHTS else os.path.join(path, name), os.path.join(directory, name))
    return directory


@cache
def _context(model_id, revision, checkpoint, reference):
    """The codec's tokens of the first 8 s of a reference recording."""
    model, _ = load_miratts(model_id, revision, checkpoint)
    return model.encode_audio(reference)


def batch_miratts(spec, requests):
    """One audio per request, or the exception that take failed with. The engine can generate
    the takes of a batch together, but they then transcribe at 22% word error rate, 12% with
    its prefix cache off, against 5% for one take per call, so the takes run in a loop."""
    import torch

    key = spec["model_id"], spec["revision"], checkpoint_file(spec)
    model, config = load_miratts(*key)
    settings = dict(
        top_p=0.95, top_k=50, temperature=0.8, max_new_tokens=1024, repetition_penalty=1.2, min_p=0.05
    )
    settings.update(spec.get("inference", {}))

    def generate(request):
        context = _context(*key, str(request.voice.reference_audio))
        (response,) = model.pipe(
            [model.codec.format_prompt(request.text, context, None)],
            gen_config=[config(random_seed=request.seed, do_sample=True, **settings)],
            do_preprocess=False,
        )
        if response.finish_reason == "length":
            return take("MiraTTS", [], SAMPLE_RATE, capped=True)
        wav = model.codec.decode(response.text, context)
        return take("MiraTTS", torch.as_tensor(wav).float().cpu().numpy(), SAMPLE_RATE)

    return each(requests, generate)


def synthesize_miratts(spec, request):
    (audio,) = batch_miratts(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_miratts.batch = batch_miratts
