"""Step-Audio-EditX: StepFun's 3B audio language model, run by vLLM, with a CosyVoice flow
vocoder, 24 kHz, Chinese, English, Japanese and Korean (no Polish), Apache 2.0. It clones the
voice of a reference recording given with its transcript, and has no voice of its own. CUDA only.

Status: run on CUDA; the published code is a source tree, not a package, fetched at a pinned
commit at load.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.sources import checkout
from examples.speech.models.takes import each, take

MODEL_ID = "stepfun-ai/Step-Audio-EditX"
MODEL_REVISION = "5fe2f8a05c2353301ad47d3c1747b262115da138"
WEIGHTS = "model-00001.safetensors"
TOKENIZER_ID = "stepfun-ai/Step-Audio-Tokenizer"
TOKENIZER_REVISION = "af7e5a3ec06175a7facae9d4100073d6e4dbb36c"
CODE = ("stepfun-ai/Step-Audio-EditX", "a652e87052c109e26f616d60971376ff47a829d4")
# vLLM's share of the GPU, upstream's default being half: on 32 GB the weights (7 GB) and
# the key-value cache of 8 full-length requests.
GPU_SHARE = 0.28


@cache
def load_step_editx(model_id, revision, checkpoint):
    import os
    import sys
    import tempfile
    from pathlib import Path

    import torch
    from huggingface_hub import snapshot_download

    os.environ["VLLM_ATTENTION_BACKEND"] = "TRITON_ATTN"
    # vLLM starts its engine as a second Python process that imports the worker's main module
    # again; inside the worker it has to run in this process.
    os.environ["VLLM_ENABLE_V1_MULTIPROCESSING"] = "0"
    sys.path.insert(0, checkout(*CODE))
    from tokenizer import StepAudioTokenizer
    from tts import StepAudioTTS

    path = Path(snapshot_download(model_id, revision=revision))
    if checkpoint is not None:
        published, path = path, Path(tempfile.mkdtemp())
        for file in published.iterdir():
            (path / file.name).symlink_to(checkpoint if file.name == WEIGHTS else file)
    tokenizer = StepAudioTokenizer(snapshot_download(TOKENIZER_ID, revision=TOKENIZER_REVISION))
    # vLLM in this process leaves the CUDA generator's state as inference tensors, which the
    # vocoder's CUDA graphs update in place: they are captured, and run, in inference mode.
    with torch.inference_mode():
        return sampled(StepAudioTTS(str(path), tokenizer, gpu_memory_utilization=GPU_SHARE))


def sampled(model):
    """`clone` takes no seed and does not say why generation stopped: every vLLM call gets
    `model.sampling` set on its sampling parameters, and its outputs are kept in `model.outputs`."""
    generate = model.llm.generate
    # A reference's tokens, features and speaker embedding are computed once per file.
    model.preprocess_prompt_wav = cache(model.preprocess_prompt_wav)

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
    from unittest.mock import patch

    import torch
    import torchaudio

    model = load_step_editx(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(temperature=0.7)
    settings.update(spec.get("inference", {}))

    def generate(request):
        model.sampling = dict(settings, seed=request.seed)
        with patch.object(torchaudio, "load", _read), torch.inference_mode():
            audio, sample_rate = model.clone(
                prompt_wav_path=str(request.voice.reference_audio),
                prompt_text=request.voice.reference_text,
                target_text=request.text,
            )
        capped = model.outputs[0].outputs[0].finish_reason == "length"
        return take("Step-Audio-EditX", audio.float().cpu().numpy(), sample_rate, capped=capped)

    return each(requests, generate)


def _read(path):
    """`torchaudio.load` of a reference: the locked torchaudio reads through TorchCodec,
    which needs FFmpeg and picks its reader by the file's suffix; a reference has none."""
    import soundfile
    import torch

    samples, rate = soundfile.read(path, dtype="float32", always_2d=True)
    return torch.from_numpy(samples.T.copy()), rate


def synthesize_step_editx(spec, request):
    (audio,) = batch_step_editx(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_step_editx.batch = batch_step_editx
