"""Step-Audio-EditX: StepFun's 3B audio language model, run by vLLM, with a CosyVoice flow
vocoder, 24 kHz, Chinese, English, Japanese and Korean (no Polish), Apache 2.0. It clones the
voice of a reference recording given with its transcript, and has no voice of its own. CUDA only.

Status: written from the published API, not run against weights; the published code is a
source tree, not a package, so a worker needs its checkout (CODE at CODE_REVISION) on PYTHONPATH.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, take

MODEL_ID = "stepfun-ai/Step-Audio-EditX"
MODEL_REVISION = "5fe2f8a05c2353301ad47d3c1747b262115da138"
WEIGHTS = "model-00001.safetensors"
TOKENIZER_ID = "stepfun-ai/Step-Audio-Tokenizer"
TOKENIZER_REVISION = "af7e5a3ec06175a7facae9d4100073d6e4dbb36c"
CODE = "https://github.com/stepfun-ai/Step-Audio-EditX"
CODE_REVISION = "a652e87052c109e26f616d60971376ff47a829d4"


@cache
def load_step_editx(model_id, revision, checkpoint):
    import os
    import tempfile
    from pathlib import Path

    from huggingface_hub import snapshot_download

    os.environ["VLLM_ATTENTION_BACKEND"] = "TRITON_ATTN"
    from tokenizer import StepAudioTokenizer
    from tts import StepAudioTTS

    path = Path(snapshot_download(model_id, revision=revision))
    if checkpoint is not None:
        published, path = path, Path(tempfile.mkdtemp())
        for file in published.iterdir():
            (path / file.name).symlink_to(checkpoint if file.name == WEIGHTS else file)
    tokenizer = StepAudioTokenizer(snapshot_download(TOKENIZER_ID, revision=TOKENIZER_REVISION))
    return sampled(StepAudioTTS(str(path), tokenizer))


def sampled(model):
    """`clone` takes no seed and does not say why generation stopped: every vLLM call gets
    `model.sampling` set on its sampling parameters, and its outputs are kept in `model.outputs`."""
    generate = model.llm.generate

    def seeded(prompts, parameters, **options):
        for name, value in model.sampling.items():
            setattr(parameters, name, value)
        model.outputs = generate(prompts, parameters, **options)
        return model.outputs

    model.llm.generate = seeded
    return model


def batch_step_editx(spec, requests):
    """One audio per request, or the exception that take failed with. `clone` generates one
    utterance per call, so the takes run in a loop."""
    model = load_step_editx(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(temperature=0.7)
    settings.update(spec.get("inference", {}))

    def generate(request):
        model.sampling = dict(settings, seed=request.seed)
        audio, sample_rate = model.clone(
            prompt_wav_path=request.voice.reference_audio,
            prompt_text=request.voice.reference_text,
            target_text=request.text,
        )
        capped = model.outputs[0].outputs[0].finish_reason == "length"
        return take("Step-Audio-EditX", audio.float().cpu().numpy(), sample_rate, capped=capped)

    return each(requests, generate)


def synthesize_step_editx(spec, request):
    (audio,) = batch_step_editx(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_step_editx.batch = batch_step_editx
