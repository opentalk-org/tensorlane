"""IndexTTS-2: bilibili's 1.5B autoregressive model with emotion control at 22.05 kHz,
Chinese and English (no Polish), bilibili Model License, clones the voice of a reference
recording (no transcript used).

Status: written from the published API, not run against weights; the package fetches its
auxiliary models (w2v-BERT, MaskGCT codec, CAM++, BigVGAN) itself, at no pinned revision.
"""

from contextlib import contextmanager
from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "IndexTeam/IndexTTS-2"
MODEL_REVISION = "740dcaff396282ffb241903d150ac011cd4b1ede"
WEIGHTS = "gpt.pth"


@cache
def load_indextts(model_id, revision, checkpoint):
    with hub_cache_kept():
        from indextts.infer_v2 import IndexTTS2

    return index_model(IndexTTS2, model_id, revision, checkpoint, use_fp16=True)


@contextmanager
def hub_cache_kept():
    """The package sets `HF_HUB_CACHE` to `./checkpoints/hf_cache` when it is imported: the
    Hub client reads its cache directory first (in its `constants` module, which
    `import huggingface_hub` alone does not load), and the variable is put back."""
    import os

    from huggingface_hub import constants  # noqa: F401

    cache = os.environ.get("HF_HUB_CACHE")
    try:
        yield
    finally:
        if cache is None:
            os.environ.pop("HF_HUB_CACHE", None)
        else:
            os.environ["HF_HUB_CACHE"] = cache


def index_model(runtime, model_id, revision, checkpoint, **precision):
    import os
    import tempfile

    import torch
    from huggingface_hub import snapshot_download
    from omegaconf import OmegaConf

    device = "cuda" if torch.cuda.is_available() else "cpu"
    path = snapshot_download(model_id, revision=revision)
    config = f"{path}/config.yaml"
    if checkpoint is not None:
        settings = OmegaConf.load(config)
        # The package joins this name to the model directory; an absolute path stays itself.
        settings.gpt_checkpoint = os.path.abspath(checkpoint)
        config = os.path.join(tempfile.mkdtemp(), "config.yaml")
        OmegaConf.save(settings, config)
    return runtime(cfg_path=config, model_dir=path, device=device, use_cuda_kernel=False, **precision)


def batch_indextts(spec, requests):
    """One audio per request, or the exception that take failed with. IndexTTS generates
    one utterance per call, so the takes run in a loop."""
    model = load_indextts(spec["model_id"], spec["revision"], checkpoint_file(spec))
    return index_takes("IndexTTS-2", model, spec, requests, lambda request: {})


def index_takes(name, model, spec, requests, language):
    import warnings

    settings = dict(
        top_p=0.8, top_k=30, temperature=0.8, num_beams=3, repetition_penalty=10.0, max_mel_tokens=1500
    )
    settings.update(spec.get("inference", {}))

    def generate(request):
        seed_torch(request.seed)
        with warnings.catch_warnings(record=True) as raised:
            warnings.simplefilter("always")
            sample_rate, samples = model.infer(
                spk_audio_prompt=str(request.voice.reference_audio),
                text=request.text,
                output_path=None,
                **language(request),
                **settings,
            )
        # `infer` says that a segment stopped at `max_mel_tokens` only in this warning.
        capped = any("max_mel_tokens" in str(warning.message) for warning in raised)
        return take(name, samples.reshape(-1) / 32768, sample_rate, capped=capped)

    return each(requests, generate)


def synthesize_indextts(spec, request):
    (audio,) = batch_indextts(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_indextts.batch = batch_indextts
