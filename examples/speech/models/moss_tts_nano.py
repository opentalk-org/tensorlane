"""MOSS-TTS-Nano: OpenMOSS's 0.1B autoregressive model over a 48 kHz stereo codec, 20 languages
(Polish and English included), Apache 2.0, clones the voice of a reference recording (no
transcript used); without a reference it speaks in a voice of its own.

Status: written from the published API, not run against weights.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "OpenMOSS-Team/MOSS-TTS-Nano"
MODEL_REVISION = "44502f80dbf9743528fa921cc544d662c685ebec"
WEIGHTS = "pytorch_model.bin"
CODEC_ID = "OpenMOSS-Team/MOSS-Audio-Tokenizer-Nano"
CODEC_REVISION = "6aa02b01e445cc585582cf0ba480bc3ea6c8dd68"


@cache
def load_moss_tts_nano(model_id, revision, checkpoint):
    import torch
    from huggingface_hub import snapshot_download
    from transformers import AutoModelForCausalLM

    device = "cuda" if torch.cuda.is_available() else "cpu"
    model = AutoModelForCausalLM.from_pretrained(
        snapshot_download(model_id, revision=revision), trust_remote_code=True
    )
    if checkpoint is not None:
        model.load_state_dict(torch.load(checkpoint, map_location="cpu", weights_only=True))
    model.config.audio_tokenizer_pretrained_name_or_path = snapshot_download(
        CODEC_ID, revision=CODEC_REVISION
    )
    model.to(device=device, dtype=torch.bfloat16 if device == "cuda" else torch.float32)
    model._set_attention_implementation("sdpa")
    return model.eval()


def batch_moss_tts_nano(spec, requests):
    """One audio per request, or the exception that take failed with. `inference` takes one
    text per call, so the takes run in a loop."""
    import tempfile

    model = load_moss_tts_nano(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(
        max_new_frames=375,
        voice_clone_max_text_tokens=75,
        text_temperature=1.0,
        text_top_p=1.0,
        text_top_k=50,
        audio_temperature=0.8,
        audio_top_p=0.95,
        audio_top_k=25,
        audio_repetition_penalty=1.2,
    )
    settings.update(spec.get("inference", {}))

    def generate(request):
        seed_torch(request.seed)
        reference = request.voice.reference_audio
        result = model.inference(
            text=request.text,
            output_audio_path=f"{scratch}/take.wav",
            mode="continuation" if reference is None else "voice_clone",
            prompt_audio_path=None if reference is None else str(reference),
            do_sample=True,
            **settings,
        )
        # The chunks of a long text come back joined: the cap shows only on a one-chunk take.
        capped = (
            len(result["voice_clone_text_chunks"]) == 1
            and len(result["audio_token_ids"]) >= settings["max_new_frames"]
        )
        samples = result["waveform"].float().mean(dim=0).cpu().numpy()
        return take("MOSS-TTS-Nano", samples, result["sample_rate"], capped=capped)

    with tempfile.TemporaryDirectory() as scratch:
        return each(requests, generate)


def synthesize_moss_tts_nano(spec, request):
    (audio,) = batch_moss_tts_nano(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_moss_tts_nano.batch = batch_moss_tts_nano
