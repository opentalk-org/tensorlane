"""Parler-TTS Mini v1: Hugging Face's 878M text-described speech model over a 44.1 kHz DAC codec,
English only (no Polish), Apache 2.0. It does not clone: the voice is the one that the text
`voice.parameters["description"]` describes (a neutral narrator when there is none).

Status: written from the published API, not run against weights.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "parler-tts/parler-tts-mini-v1"
MODEL_REVISION = "0392b9451a601e528fd863bbb0598431fee810d9"
WEIGHTS = "model.safetensors"
DESCRIPTION = (
    "A speaker delivers a neutral speech with a moderate speed and pitch. The recording is of very "
    "high quality, with the speaker's voice sounding clear and very close up."
)
# Samples per codec frame.
HOP = 512


@cache
def load_parler(model_id, revision, checkpoint):
    import torch
    from huggingface_hub import snapshot_download
    from parler_tts import ParlerTTSForConditionalGeneration
    from transformers import AutoTokenizer

    device = "cuda" if torch.cuda.is_available() else "cpu"
    path = snapshot_download(model_id, revision=revision)
    model = ParlerTTSForConditionalGeneration.from_pretrained(path)
    if checkpoint is not None:
        from safetensors.torch import load_file

        model.load_state_dict(load_file(checkpoint))
    return model.to(device).eval(), AutoTokenizer.from_pretrained(path)


def batch_parler(spec, requests):
    """One audio per request, or the exception that take failed with. `generate` takes a
    padded batch, but samples every row from one random stream, so the takes run in a loop,
    each from its own seed."""
    model, tokenizer = load_parler(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(do_sample=True, temperature=1.0, max_length=2580)
    settings.update(spec.get("inference", {}))
    # The delay between codebooks takes one step per codebook out of `max_length`.
    frame_cap = settings["max_length"] - model.decoder.num_codebooks

    def generate(request):
        description = tokenizer(request.voice.parameters.get("description", DESCRIPTION), return_tensors="pt")
        prompt = tokenizer(request.text, return_tensors="pt")
        seed_torch(request.seed)
        generation = model.generate(
            input_ids=description.input_ids.to(model.device),
            attention_mask=description.attention_mask.to(model.device),
            prompt_input_ids=prompt.input_ids.to(model.device),
            prompt_attention_mask=prompt.attention_mask.to(model.device),
            return_dict_in_generate=True,
            **settings,
        )
        # A take without one valid frame comes back as a single zero sample.
        length = generation.audios_length[0] if generation.audios_length[0] > 1 else 0
        samples = generation.sequences[0, :length].float().cpu().numpy()
        return take("Parler-TTS", samples, model.config.sampling_rate, capped=length >= (frame_cap - 1) * HOP)

    return each(requests, generate)


def synthesize_parler(spec, request):
    (audio,) = batch_parler(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_parler.batch = batch_parler
