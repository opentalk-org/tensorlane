"""VibeVoice Realtime 0.5B: Microsoft's streaming-text diffusion model on a Qwen2.5 0.5B
language model, trained on English only, no Polish, MIT. It does not clone: a voice is one
of the 7 precomputed presets of the code repository (`en-Emma_woman`, `en-Carter_man`, ...),
chosen with `voice.parameters["voice"]`.

Status: run on CUDA (bfloat16) with the presets Emma, Carter and Grace: 16 takes, none
failed, 4.3 to 4.8 s per take, 3.4 GB of GPU memory; word error rate 3.1%.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "microsoft/VibeVoice-Realtime-0.5B"
MODEL_REVISION = "6bce5f06044837fe6d2c5d7a71a84f0416bd57e4"
WEIGHTS = "model.safetensors"
# The processor takes its tokenizer from the repository `preprocessor_config.json` names.
TOKENIZER_REVISION = "060db6499f32faf8b98477b0a26969ef7d8b9987"
VOICES = (
    "https://raw.githubusercontent.com/vibevoice-community/VibeVoice/"
    "952326ddb264062466a888cf32a5b2f4e803e16e/demo/voices/streaming_model"
)
SAMPLE_RATE = 24000


@cache
def load_vibevoice_realtime(model_id, revision, checkpoint):
    import torch
    from huggingface_hub import snapshot_download
    from vibevoice.modular.modeling_vibevoice_streaming_inference import (
        VibeVoiceStreamingForConditionalGenerationInference,
    )
    from vibevoice.processor.vibevoice_streaming_processor import VibeVoiceStreamingProcessor

    cuda = torch.cuda.is_available()
    path = snapshot_download(model_id, revision=revision, allow_patterns=["*.json", WEIGHTS])
    processor = VibeVoiceStreamingProcessor.from_pretrained(path, revision=TOKENIZER_REVISION)
    model = VibeVoiceStreamingForConditionalGenerationInference.from_pretrained(
        path,
        torch_dtype=torch.bfloat16 if cuda else torch.float32,
        device_map="cuda" if cuda else "cpu",
        attn_implementation="sdpa",
    )
    if checkpoint is not None:
        from safetensors.torch import load_file

        model.load_state_dict(load_file(checkpoint))
    return processor, model.eval()


@cache
def _voice(name, device):
    """A preset: the key-value caches of the four language-model passes over its voice prompt."""
    import torch

    return torch.hub.load_state_dict_from_url(
        f"{VOICES}/{name}.pt", map_location=device, file_name=f"vibevoice-{name}.pt", weights_only=False
    )


def batch_vibevoice_realtime(spec, requests):
    """One audio per request, or the exception that take failed with. The streaming
    `generate` asserts a batch of one, so the takes run in a loop."""
    import copy

    import torch

    processor, model = load_vibevoice_realtime(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(cfg_scale=1.5, ddpm_steps=5)
    settings.update(spec.get("inference", {}))
    model.set_ddpm_inference_steps(num_steps=settings["ddpm_steps"])

    def generate(request):
        voice = _voice(request.voice.parameters.get("voice", "en-Emma_woman"), str(model.device))
        inputs = processor.process_input_with_cached_prompt(
            text=request.text,
            cached_prompt=voice,
            padding=True,
            return_tensors="pt",
            return_attention_mask=True,
        )
        inputs = {
            key: value.to(model.device) if torch.is_tensor(value) else value for key, value in inputs.items()
        }
        seed_torch(request.seed)
        outputs = model.generate(
            **inputs,
            max_new_tokens=None,
            cfg_scale=settings["cfg_scale"],
            tokenizer=processor.tokenizer,
            generation_config={"do_sample": False},
            all_prefilled_outputs=copy.deepcopy(voice),
            show_progress_bar=False,
        )
        audio = outputs.speech_outputs[0]
        samples = [] if audio is None else audio.float().cpu().numpy()
        return take("VibeVoice Realtime", samples, SAMPLE_RATE, capped=bool(outputs.reach_max_step_sample[0]))

    return each(requests, generate)


def synthesize_vibevoice_realtime(spec, request):
    (audio,) = batch_vibevoice_realtime(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_vibevoice_realtime.batch = batch_vibevoice_realtime
