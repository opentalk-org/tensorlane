"""LuxTTS: a 123M-parameter ZipVoice distilled to 4 flow-matching steps, with a 48 kHz
vocoder. English only (no Polish), Apache 2.0 by its repository and model card. It clones
the voice of a reference recording; its own Whisper transcribes it, so the reference
transcript is not used.

Status: run against the weights on CUDA, English: 0.4 s per take after a 17 s first take, 4%
word error rate on 34 takes. On a CPU the package downloads the head of its repository itself
(ONNX files), so the revision and a checkpoint apply on CUDA only; that path was not run.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "YatharthS/LuxTTS"
MODEL_REVISION = "527f245a276a0eb42ea103a7a512bcfd771eb9b6"
WEIGHTS = "model.pt"


@cache
def load_luxtts(model_id, revision, checkpoint):
    """The model and the prompt it encodes from a reference recording; a checkpoint is a
    file like `model.pt`."""
    import torch
    from huggingface_hub import snapshot_download
    from zipvoice.luxvoice import LuxTTS

    device = "cuda" if torch.cuda.is_available() else "cpu"
    model = LuxTTS(snapshot_download(model_id, revision=revision), device=device)
    if checkpoint is not None:
        from zipvoice.utils.checkpoint import load_checkpoint

        load_checkpoint(filename=checkpoint, model=model.model, strict=True)
    # The whole recording: `encode_prompt` cuts it at 5 s, in the middle of a word, and a
    # take then often loses its first sentence (17% WER on 34 takes against 4%).
    return model, cache(lambda path: model.encode_prompt(path, duration=None))


def batch_luxtts(spec, requests):
    """One audio per request, or the exception that take failed with. `generate_speech`
    speaks one text per call, so the takes run in a loop."""
    model, prompt = load_luxtts(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(num_steps=4, guidance_scale=3.0, t_shift=0.5, speed=1.0, return_smooth=False)
    settings.update(spec.get("inference", {}))

    def generate(request):
        encoded = prompt(str(request.voice.reference_audio))
        seed_torch(request.seed)
        # The length is predicted from the text and the prompt: there is no cap to reach.
        wav = model.generate_speech(request.text, encoded, **settings)
        return take("LuxTTS", wav.squeeze().numpy(), 24000 if settings["return_smooth"] else 48000)

    return each(requests, generate)


def synthesize_luxtts(spec, request):
    (audio,) = batch_luxtts(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_luxtts.batch = batch_luxtts
