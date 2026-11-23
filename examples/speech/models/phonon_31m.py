"""Phonon 31m: Gradium's Pocket-TTS derivative on the Rust `ptts` runtime, 41.1M parameters
(30.8M flow LM + Mimi), English only (no Polish), Apache 2.0. No local cloning: it speaks
the checkpoint's default voice (`voice.parameters["voice"]` absent or `default`) or a named
voice of the `gradium/phonon-voices` catalog.

Status: run against the weights on the CPU: 1.7 s per take, 3.1% word error rate on 102 takes.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.side_by_side import side_by_side
from examples.speech.models.takes import take

MODEL_ID = "gradium/phonon-31m-en"
MODEL_REVISION = "92741c5b07d085ff840e26fea8ce43110b87852f"
WEIGHTS = "model.safetensors"
FILES = ["config.json", "tokenizer.json", WEIGHTS, "default-voice.safetensors"]
THREADS = 8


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

    # Before any model loads: `ptts` builds its pool once, by default a thread per two cores (47 of 96:
    # 2.1 s for 6 s of speech against 1.2 s), and the samples differ slightly with the pool's size.
    ptts.set_num_threads(THREADS)
    device = "cuda" if "cuda" in ptts.available_devices() else "cpu"
    path = snapshot_download(model_id, revision=revision, allow_patterns=FILES)
    if checkpoint is not None:
        path = with_weights(path, checkpoint)
    return cache(lambda language: ptts.TTS(str(path), device=device, lang=language))


def phonon_takes(models, spec, requests):
    """One audio per request, or the exception that take failed with. `ptts` synthesizes
    one text per call and releases the interpreter lock, so the takes of a batch run side by
    side, each with its own seed."""
    settings = dict(temperature=0.3)
    settings.update(spec.get("inference", {}))

    for language in {request.language for request in requests}:
        models(language)  # loaded before the threads ask for it

    def generate(request):
        model = models(request.language)
        # `ptts` ends a chunk at its frame budget without saying so: the cap cannot be observed.
        voice = request.voice.parameters.get("voice", "default")
        samples = model.synth(
            request.text, voice=None if voice == "default" else voice, seed=request.seed, **settings
        )
        return take("Phonon", samples, model.sample_rate)

    return side_by_side(requests, generate)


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
