"""VibeVoice 1.5B: Microsoft's next-token diffusion model on a Qwen2.5 1.5B language model,
English and Chinese, no Polish, MIT. It clones the voice of a reference recording (no
transcript used).

Status: written from the published API, not run against weights.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "microsoft/VibeVoice-1.5B"
MODEL_REVISION = "c00898d257e6b46004e3e2866a47534085fb685a"
# The processor takes its tokenizer from the repository `preprocessor_config.json` names.
TOKENIZER_REVISION = "8faed761d45a263340a0528343f099c05c9a4323"
SAMPLE_RATE = 24000


@cache
def load_vibevoice_15b(model_id, revision, checkpoint):
    import torch
    from huggingface_hub import snapshot_download
    from vibevoice.modular.modeling_vibevoice_inference import VibeVoiceForConditionalGenerationInference
    from vibevoice.processor.vibevoice_processor import VibeVoiceProcessor

    cuda = torch.cuda.is_available()
    path = snapshot_download(model_id, revision=revision, allow_patterns=["*.json", "*.safetensors"])
    processor = VibeVoiceProcessor.from_pretrained(path, revision=TOKENIZER_REVISION)
    model = VibeVoiceForConditionalGenerationInference.from_pretrained(
        path,
        torch_dtype=torch.bfloat16 if cuda else torch.float32,
        device_map="cuda" if cuda else "cpu",
        attn_implementation="sdpa",
    )
    if checkpoint is not None:
        from safetensors.torch import load_file

        model.load_state_dict(load_file(checkpoint))
    return processor, model.eval()


def batch_vibevoice_15b(spec, requests):
    """One audio per request, or the exception that take failed with. `generate` takes a
    padded batch, but it draws the diffusion noise of all its rows from one stream and
    passes no row index to the sampler, so the takes run in a loop, each from its seed."""
    import torch

    processor, model = load_vibevoice_15b(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(cfg_scale=1.3, ddpm_steps=10)
    settings.update(spec.get("inference", {}))
    model.set_ddpm_inference_steps(num_steps=settings["ddpm_steps"])

    def generate(request):
        reference = request.voice.reference_audio
        inputs = processor(
            text=["Speaker 1: " + request.text.replace("\n", " ")],
            voice_samples=None if reference is None else [[str(reference)]],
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
        )
        audio = outputs.speech_outputs[0]
        samples = [] if audio is None else audio.float().cpu().numpy()
        return take("VibeVoice 1.5B", samples, SAMPLE_RATE, capped=bool(outputs.reach_max_step_sample[0]))

    return each(requests, generate)


def synthesize_vibevoice_15b(spec, request):
    (audio,) = batch_vibevoice_15b(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_vibevoice_15b.batch = batch_vibevoice_15b
