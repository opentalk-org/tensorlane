"""KittenTTS 2: KittenML's 1.7B speech language model over S3 codec tokens (ternary weights),
16 languages by voice (Polish and English included), Stellon Labs Community License. It
clones the voice of a reference recording with its transcript; without a recording,
`voice.parameters["voice"]` names one of its 115 built-in voices.

Status: run on CUDA (RTX 5090, vLLM in bfloat16), Polish and English: 0.6 s per take in batches
of 16 after a first batch of 45 s; vLLM compiles for 4 minutes more the first time on a machine.
"""

from functools import cache
from pathlib import Path

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, take

MODEL_ID = "KittenML/kitten-tts-2"
MODEL_REVISION = "c93cb7c271baa51d9ae8204d5277988906f235a2"
WEIGHTS = "lm/model-ternary.safetensors"
FILES = ["config.json", "lm/*.json", "lm/*.txt", WEIGHTS, "voices/*", "speaker/*"]
VOICES = {"en": "Bruno", "pl": "PolishNewsAnchor"}
# vLLM's share of the GPU, its default being half: on 32 GB the weights and the key-value cache
# of 8 full-length requests.
VLLM = dict(quantization=None, gpu_memory_utilization=0.25)


@cache
def load_kittentts2(model_id, revision, checkpoint):
    """The model: on CUDA its language model runs in vLLM, the package's fast engine, in bfloat16
    as the Torch engine does."""
    import os

    import torch
    from huggingface_hub import snapshot_download
    from kittenml import KittenTTS

    path = snapshot_download(model_id, revision=revision, allow_patterns=FILES)
    if checkpoint is not None:
        import tempfile

        # The package loads a directory: the published one, with the checkpoint as its weights file.
        published, path = Path(path), Path(tempfile.mkdtemp())
        (path / "lm").mkdir()
        for file in [*published.iterdir(), *(published / "lm").iterdir()]:
            if file.name != "lm":
                os.symlink(file, path / file.relative_to(published))
        (path / WEIGHTS).unlink()
        os.symlink(checkpoint, path / WEIGHTS)
    if not torch.cuda.is_available():
        return KittenTTS(str(path), device="cpu")
    # vLLM starts its engine as a second Python process that imports the worker's main module
    # again; inside the worker it has to run in this process.
    os.environ["VLLM_ENABLE_V1_MULTIPROCESSING"] = "0"
    return KittenTTS(str(path), device="cuda", backend="vllm", vllm_options=VLLM)


def batch_kittentts2(spec, requests):
    """One audio per request, or the exception that take failed with. In vLLM the text chunks of
    all takes run as one batch, each sampling from its take's seed; the Torch engine speaks one
    text per call, so its takes run in a loop."""
    model = load_kittentts2(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(preset="stable", max_new_tokens=1000)
    settings.update(spec.get("inference", {}))

    def call(request):
        reference = request.voice.reference_audio
        if reference is None:
            speaker = dict(voice=request.voice.parameters.get("voice", VOICES[request.language]))
        else:
            speaker = dict(reference=str(reference), reference_text=request.voice.reference_text)
        # `max_new_tokens` is a budget per text chunk and `generate` returns the joined,
        # silence-trimmed chunks: a take that reached it cannot be told apart.
        return dict(
            text=request.text,
            normalize=request.language == "en",
            advanced={"seed": request.seed},
            **speaker,
            **settings,
        )

    def generate(request):
        return take("KittenTTS 2", model.generate(**call(request)), model.sample_rate)

    if model.backend != "vllm":
        return each(requests, generate)
    # `generate` asks the engine for one text chunk at a time. Every take runs twice: with an
    # engine that only collects its requests, which vLLM then answers together, and with an
    # engine that hands each chunk its answer.
    engine, asked = model.model, []

    def collect(*request):
        asked.append(engine.prepare_request(*request))
        return []

    def chunks(request):
        first = len(asked)
        try:
            # Without tokens a chunk decodes to nothing: this pass makes no audio.
            for _ in model.generate_stream(**call(request)):
                pass
        except Exception:
            del asked[first:]
            raise
        return range(first, len(asked))

    def answered(take_chunks):
        request, chunks = take_chunks
        if isinstance(chunks, Exception):
            raise chunks
        answers = iter([tokens[chunk] for chunk in chunks])
        engine.generate_tokens = lambda *request: next(answers)
        return generate(request)

    engine.generate_tokens = collect
    try:
        asked_by = each(requests, chunks)
        made = engine.engine.generate(*map(list, zip(*asked, strict=True)), use_tqdm=False) if asked else []
        low, high = model.token_map.audio_id_base, model.token_map.audio_id_end
        tokens = [[token - low for token in one.outputs[0].token_ids if low <= token < high] for one in made]
        return each(list(zip(requests, asked_by, strict=True)), answered)
    finally:
        del engine.generate_tokens


def synthesize_kittentts2(spec, request):
    (audio,) = batch_kittentts2(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_kittentts2.batch = batch_kittentts2
