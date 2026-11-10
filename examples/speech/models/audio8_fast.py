"""Audio8 TTS 0.6B (compiled): the 601M Audio8 TTS Preview 0.6B weights run by ScrappyLabs'
static-shape rewrite of the generate loop under `torch.compile` (CUDA only, one utterance
per call). 11 languages (Polish and English included), Apache 2.0, clones the voice of a
reference recording and its transcript.

Status: written from the published API, not run against weights.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "Audio8/Audio8-TTS-Preview-0.6b"
MODEL_REVISION = "20e519d6e2c485ea1544f95f1fcaa6de6712bfc2"
WEIGHTS = "model.safetensors"
CODE_ID = "scrappylabsai/audio8-tts-fastpath"
CODE_REVISION = "a6093ce31f6685f3119bca010f93cf61d197aade"


@cache
def load_audio8_fast(model_id, revision, checkpoint):
    import importlib.util

    import torch
    from huggingface_hub import hf_hub_download, snapshot_download

    source = importlib.util.spec_from_file_location(
        "fast_arktts", hf_hub_download(CODE_ID, "fast_arktts.py", revision=CODE_REVISION)
    )
    fast = importlib.util.module_from_spec(source)
    source.loader.exec_module(fast)
    device = "cuda" if torch.cuda.is_available() else "cpu"
    model, processor = fast.load_model(snapshot_download(model_id, revision=revision), device=device)
    if checkpoint is not None:
        from safetensors.torch import load_file

        model.load_state_dict(load_file(checkpoint))
    return fast, model, processor


@cache
def _generator(model_id, revision, checkpoint, settings):
    """The compiled generate loop; its sampling settings are constants of the compiled frame."""
    fast, model, _ = load_audio8_fast(model_id, revision, checkpoint)
    return fast.FastArktts(model, **dict(settings)).compile()


def batch_audio8_fast(spec, requests):
    """One audio per request, or the exception that take failed with. The compiled loop has
    a fixed batch of one, so the takes run in a loop."""
    fast, model, processor = load_audio8_fast(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(max_new_tokens=1024, temperature=0.7, top_p=0.9, top_k=50)
    settings.update(spec.get("inference", {}))
    generator = _generator(
        spec["model_id"], spec["revision"], checkpoint_file(spec), tuple(sorted(settings.items()))
    )

    def generate(request):
        seed_torch(request.seed)
        reference = request.voice.reference_audio
        prompt, mask = fast.build_prompt(
            model,
            processor,
            request.text,
            reference_audio=None if reference is None else str(reference),
            reference_text=request.voice.reference_text,
        )
        waveforms, lengths = model.decode_audio(generator.generate(prompt, mask))
        samples = waveforms[0, : int(lengths[0])].float().cpu().numpy()
        return take("Audio8", samples, model.config.codec_sample_rate, capped=not bool(generator.finished[0]))

    return each(requests, generate)


def synthesize_audio8_fast(spec, request):
    (audio,) = batch_audio8_fast(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_audio8_fast.batch = batch_audio8_fast
