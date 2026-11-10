"""Phonon 31m: Gradium's Pocket-TTS derivative on the Rust `ptts` runtime, 41.1M parameters
(30.8M flow LM + Mimi), English only (no Polish), Apache 2.0. No local cloning: it speaks
the checkpoint's default voice or a named voice of the `gradium/phonon-voices` catalog.

Status: written from the published API, not run against weights.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, take

MODEL_ID = "gradium/phonon-31m-en"
MODEL_REVISION = "92741c5b07d085ff840e26fea8ce43110b87852f"
WEIGHTS = "model.safetensors"
FILES = ["config.json", "tokenizer.json", WEIGHTS, "default-voice.safetensors"]


def with_weights(path, checkpoint):
    """A folder of links to the files of the checkpoint folder `path`, its weights being
    the file `checkpoint`: `ptts` finds the weights by name beside `config.json`."""
    import tempfile
    from pathlib import Path

    folder = Path(tempfile.mkdtemp())
    for name in FILES:
        (folder / name).symlink_to(checkpoint if name == WEIGHTS else Path(path, name))
    return folder


@cache
def load_phonon_31m(model_id, revision, checkpoint):
    """The model per text language: `ptts.TTS` fixes how text is normalized when it loads."""
    import ptts
    from huggingface_hub import snapshot_download

    device = "cuda" if "cuda" in ptts.available_devices() else "cpu"
    path = snapshot_download(model_id, revision=revision, allow_patterns=FILES)
    if checkpoint is not None:
        path = with_weights(path, checkpoint)
    return cache(lambda language: ptts.TTS(str(path), device=device, lang=language))


def phonon_takes(models, spec, requests):
    """One audio per request, or the exception that take failed with. `ptts` synthesizes
    one text per call, so the takes run in a loop."""
    settings = dict(temperature=0.3)
    settings.update(spec.get("inference", {}))

    def generate(request):
        model = models(request.language)
        # `ptts` ends a chunk at its frame budget without saying so: the cap cannot be observed.
        samples = model.synth(
            request.text, voice=request.voice.parameters.get("voice"), seed=request.seed, **settings
        )
        return take("Phonon", samples, model.sample_rate)

    return each(requests, generate)


def batch_phonon_31m(spec, requests):
    return phonon_takes(
        load_phonon_31m(spec["model_id"], spec["revision"], checkpoint_file(spec)), spec, requests
    )


def synthesize_phonon_31m(spec, request):
    (audio,) = batch_phonon_31m(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_phonon_31m.batch = batch_phonon_31m
