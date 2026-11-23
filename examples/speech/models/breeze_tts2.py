"""Breeze TTS 2: BreezeBlue's 3.47B streaming model (a backbone and a depth decoder over
16 codebooks at 12.5 frames a second, 24 kHz), CUDA only. English and Chinese: no Polish.
BreezeBlue Research and Non-Commercial License (weights), Apache 2.0 (code). It clones the
voice of a reference recording and its transcript.

Status: run on CUDA with upstream's `fast_all` CUDA graphs: 2.1 s per take after a 41 s first
take, 10 GB of GPU memory, 1.9% word error rate on the 136 English takes.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.sources import checkout
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "BreezeBlue/Breeze-TTS-2"
MODEL_REVISION = "3e28c5151381a722f1d8661b4118c298caa77aa4"
CODE_ID = "breezeblue-ai/breeze-tts"
CODE_REVISION = "ca632ce6c4d05f7985da4eab29b1a5d445b43f7b"


@cache
def load_breeze_tts2(model_id, revision, checkpoint):
    import sys
    from pathlib import Path

    import torch
    from huggingface_hub import snapshot_download

    sys.path.insert(0, checkout(CODE_ID, CODE_REVISION))
    from breeze_infer.runtime import update_generation_config_for_breeze
    from qwen_tts import Qwen3TTSTokenizer
    from transformers import AutoTokenizer

    from models.breeze import BreezeForConditionalGeneration
    from models.breeze_config import BreezeConfig

    device = "cuda:0" if torch.cuda.is_available() else "cpu"
    path = Path(snapshot_download(model_id, revision=revision))
    config = BreezeConfig.from_pretrained(path)
    # The checkpoint asks for flash-attn in its text encoder, a package this environment does not hold.
    config.text_encoder_config.preferred_attn_implementation = "sdpa"
    model = BreezeForConditionalGeneration.from_pretrained(
        path, config=config, dtype=torch.bfloat16, attn_implementation="eager"
    )
    model.to(device).eval()
    update_generation_config_for_breeze(model)
    if checkpoint is not None:
        from safetensors.torch import load_file

        model.load_state_dict(load_file(checkpoint))
    codec = Qwen3TTSTokenizer.from_pretrained(str(path / "audio_tokenizer"), device_map=device)
    return AutoTokenizer.from_pretrained(path), model, codec


@cache
def _runtime(model_id, revision, checkpoint, settings):
    """The streaming runtime of one set of generation settings; it keeps its caches across takes."""
    tokenizer, model, codec = load_breeze_tts2(model_id, revision, checkpoint)
    from models.fast_streaming import FastBreezeStreamingRuntime, FastStreamingConfig

    # Upstream's `--fast-all`: every stage replays CUDA graphs, captured when a shape first appears.
    return FastBreezeStreamingRuntime(
        model, codec, FastStreamingConfig(fast_all=True, **dict(settings)), tokenizer=tokenizer
    )


def batch_breeze_tts2(spec, requests):
    """One audio per request, or the exception that take failed with. The runtime streams
    one request per call, so the takes run in a loop."""
    import numpy as np

    tokenizer, model, codec = load_breeze_tts2(spec["model_id"], spec["revision"], checkpoint_file(spec))
    from breeze_infer.templates import get_template, prepare_inputs

    settings = dict(
        instruction="Speak clearly and naturally.",
        guidance_scale=1.0,
        max_new_tokens=1500,
        max_seq_len=2048,
        repetition_penalty=1.1,
    )
    settings.update(spec.get("inference", {}))
    instruction, guidance_scale = settings.pop("instruction"), settings.pop("guidance_scale")
    runtime = _runtime(
        spec["model_id"], spec["revision"], checkpoint_file(spec), tuple(sorted(settings.items()))
    )

    def generate(request):
        seed_torch(request.seed)
        prompt = {"id": request.case_id, "text": request.text, "speaker": "S0", "instruction": instruction}
        template = "tts_instruction"
        if request.voice.reference_audio is not None:
            prompt["ref_audio_path"] = str(request.voice.reference_audio)
            prompt["ref_text"] = request.voice.reference_text
            template = "ref_edit_tata"
        inputs = prepare_inputs(
            tokenizer,
            codec,
            model,
            [prompt],
            get_template(template),
            guidance_scale=guidance_scale,
            guidance_scale_ref=None,
            guidance_scale_ins=None,
        )
        chunks = list(runtime.iter_audio_chunks(inputs, request_id=request.case_id))
        samples = np.concatenate([chunk.audio for chunk in chunks]) if chunks else []
        # A take cut off at `max_seq_len` positions of prompt and audio cannot be told from a finished one.
        frames = sum(chunk.codec_frames for chunk in chunks)
        return take("Breeze TTS 2", samples, runtime.sample_rate, capped=frames >= settings["max_new_tokens"])

    return each(requests, generate)


def synthesize_breeze_tts2(spec, request):
    (audio,) = batch_breeze_tts2(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_breeze_tts2.batch = batch_breeze_tts2
