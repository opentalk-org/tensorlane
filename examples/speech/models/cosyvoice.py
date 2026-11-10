"""CosyVoice 3 (Fun-CosyVoice3-0.5B-2512): FunAudioLLM's 0.5B speech language model with a
flow-matching decoder, 24 kHz, Apache 2.0. Chinese, English, Japanese, Korean, German, Spanish,
French, Italian and Russian, no Polish. It clones the voice of a reference recording and its
transcript.

Status: written from the published API, not run against weights.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "FunAudioLLM/Fun-CosyVoice3-0.5B-2512"
MODEL_REVISION = "29e01c4e8d000f4bcd70751be16fa94bf3d85a18"
WEIGHTS = "llm.pt"
FILES = [
    "cosyvoice3.yaml",
    WEIGHTS,
    "flow.pt",
    "hift.pt",
    "campplus.onnx",
    "speech_tokenizer_v3.onnx",
    "CosyVoice-BlankEN/*",
]
CODE = ("FunAudioLLM/CosyVoice", "074ca6dc9e80a2f424f1f74b48bdd7d3fea531cc")
MATCHA = ("shivammehta25/Matcha-TTS", "dd9105b34bf2be2230f4aa1e4769fb586a3c824e")
SYSTEM = "You are a helpful assistant.<|endofprompt|>"


def checkout(repository, commit):
    """The directory of a code repository that ships no package, unpacked once at one commit."""
    import tarfile
    import urllib.request
    from pathlib import Path

    from huggingface_hub import constants

    target = Path(constants.HF_HOME, "code", f"{repository.split('/')[1]}-{commit}")
    if not target.exists():
        with urllib.request.urlopen(f"https://github.com/{repository}/archive/{commit}.tar.gz") as archive:
            tarfile.open(fileobj=archive, mode="r|gz").extractall(target.parent, filter="data")
    return str(target)


@cache
def load_cosyvoice(model_id, revision, checkpoint):
    import sys

    import torch
    from huggingface_hub import snapshot_download

    sys.path[:0] = [checkout(*CODE), checkout(*MATCHA)]
    from cosyvoice.cli.cosyvoice import CosyVoice3

    model = CosyVoice3(snapshot_download(model_id, revision=revision, allow_patterns=FILES))
    if checkpoint is not None:
        device = "cuda" if torch.cuda.is_available() else "cpu"
        model.model.llm.load_state_dict(torch.load(checkpoint, map_location=device, weights_only=True))
    return model


def batch_cosyvoice(spec, requests):
    """One audio per request, or the exception that take failed with. `inference_zero_shot`
    takes one text per call, so the takes run in a loop."""
    import numpy as np

    model = load_cosyvoice(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(speed=1.0, text_frontend=True)
    settings.update(spec.get("inference", {}))

    def generate(request):
        seed_torch(request.seed)
        voice = request.voice
        # The LM stops a sentence at 20 speech tokens per text token without saying so: the
        # cap cannot be observed.
        sentences = model.inference_zero_shot(
            request.text, SYSTEM + voice.reference_text, str(voice.reference_audio), stream=False, **settings
        )
        samples = [sentence["tts_speech"].reshape(-1).cpu().numpy() for sentence in sentences]
        return take("CosyVoice 3", np.concatenate(samples or [[]]), model.sample_rate)

    return each(requests, generate)


def synthesize_cosyvoice(spec, request):
    (audio,) = batch_cosyvoice(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_cosyvoice.batch = batch_cosyvoice
