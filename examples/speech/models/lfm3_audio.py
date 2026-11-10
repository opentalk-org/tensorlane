"""LFM3-Audio 2B: Liquid AI's 2.0B speech and text model, used here for speech synthesis
only. 18 languages (Polish and English included), LFM Open License v1.0. It does not clone
voices: `voice.parameters["voice"]` is `female` or `male`, and each take samples its speaker.

Status: written from the published API, not run against weights.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "LiquidAI/LFM3-Audio-2B"
MODEL_REVISION = "2d6c1f99c129b3ef07a8d168bc0ff08e2bdb93f1"
WEIGHTS = "model.safetensors"
SAMPLE_RATE = 24000
LANGUAGES = {"en": "American English", "pl": "Polish"}


@cache
def load_lfm3_audio(model_id, revision, checkpoint):
    """The model, its processor and its codec, from the revision's own modeling code."""
    import torch
    from transformers import AutoModelForMultimodalLM, AutoProcessor

    device = "cuda" if torch.cuda.is_available() else "cpu"
    model = AutoModelForMultimodalLM.from_pretrained(
        model_id,
        revision=revision,
        dtype=torch.bfloat16 if device == "cuda" else torch.float32,
        device_map=device,
        trust_remote_code=True,
    ).eval()
    if checkpoint is not None:
        from safetensors.torch import load_file

        model.load_state_dict(load_file(checkpoint))
    processor = AutoProcessor.from_pretrained(model_id, revision=revision, trust_remote_code=True)
    return model, processor, processor.audio_tokenizer.to(device=device).eval()


def batch_lfm3_audio(spec, requests):
    """One audio per request, or the exception that take failed with. `generate` accepts a
    batch of prompts, but every row draws from the one global PyTorch generator, so a take
    could not follow its own seed: the takes run in a loop."""
    import torch

    model, processor, codec = load_lfm3_audio(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(
        max_new_tokens=256,
        audio_temperature=1.0,
        audio_top_k=128,
        audio_repetition_penalty=1.1,
        audio_repetition_window=4096,
    )
    settings.update(spec.get("inference", {}))

    @torch.no_grad()
    def generate(request):
        language = LANGUAGES.get(request.language, request.language)
        voice = request.voice.parameters.get("voice", "female")
        conversation = [
            {"role": "system", "content": f"Perform TTS in {language} using a {voice} voice."},
            {"role": "user", "content": request.text},
            {"role": "assistant", "content": "<|audio_start|>"},
        ]
        inputs = processor.apply_chat_template(
            conversation, continue_final_message=True, tokenize=True, return_dict=True, return_tensors="pt"
        ).to(model.device)
        seed_torch(request.seed)
        output = model.generate(**inputs, return_dict_in_generate=True, **settings)
        frames = int(output.audio_lengths[0])
        # Every generated slot is a speech frame until the end-of-audio frame, which is not returned.
        capped = frames >= settings["max_new_tokens"]
        samples = []
        if frames and not capped:
            samples = codec.decode(output.audio_codes[:1, :, :frames]).audio_values[0].float().cpu().numpy()
        return take("LFM3-Audio", samples, SAMPLE_RATE, capped=capped)

    return each(requests, generate)


def synthesize_lfm3_audio(spec, request):
    (audio,) = batch_lfm3_audio(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_lfm3_audio.batch = batch_lfm3_audio
