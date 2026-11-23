"""Scylla's Band: a duration and flow-matching model on LiteRT (CPU), about 131M parameters,
English, Spanish, Italian, French, German and Vietnamese (no Polish), Apache 2.0.
Fourteen fixed voices, no cloning.

Status: run against the weights on the CPU: 1.9 s per take, 5.1% word error rate on 102 takes.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, take

MODEL_ID = "spybyscript/scyllasband"
MODEL_REVISION = "b0fe862261f24923fe94eb5527e5e4f64285c93a"
BUNDLE = "litert"
WEIGHTS = "litert/vector_estimator.tflite"


def with_weights(bundle, checkpoint):
    """A folder of links to the files of `bundle`, its flow graphs being the file
    `checkpoint`: the runtime finds each graph file by its path in the bundle."""
    import tempfile
    from pathlib import Path

    folder = Path(tempfile.mkdtemp())
    for file in Path(bundle).rglob("*"):
        if file.is_file():
            name = file.relative_to(bundle)
            (folder / name).parent.mkdir(parents=True, exist_ok=True)
            (folder / name).symlink_to(checkpoint if name.as_posix() == WEIGHTS else file)
    return folder


@cache
def load_scyllasband(model_id, revision, checkpoint):
    from huggingface_hub import snapshot_download
    from scyllasband import ScyllasBandRuntime

    bundle = f"{snapshot_download(model_id, revision=revision, allow_patterns=f'{BUNDLE}/**')}/{BUNDLE}"
    if checkpoint is not None:
        bundle = with_weights(bundle, checkpoint)
    return ScyllasBandRuntime.from_bundle(bundle, backend=BUNDLE)


def batch_scyllasband(spec, requests):
    """One audio per request, or the exception that take failed with. The runtime renders
    one text per call, so the takes run in a loop. It refuses a sentence longer than its
    graphs (`OverlongError`) instead of cutting it: there is no silent cap."""
    model = load_scyllasband(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(steps=None, sampler=None, temperature=1.0, speed=1.0)
    settings.update(spec.get("inference", {}))

    def generate(request):
        import scyllasband

        result = model.synthesize(
            scyllasband.SynthesisRequest(
                request.text,
                request.voice.parameters.get("voice", "tuesday"),
                language=request.language,
                seed=request.seed,
                **settings,
            )
        )
        return take("Scylla's Band", result.audio, result.sample_rate)

    return each(requests, generate)


def synthesize_scyllasband(spec, request):
    (audio,) = batch_scyllasband(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_scyllasband.batch = batch_scyllasband
