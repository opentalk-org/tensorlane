"""Zonos v0.1 (transformer): Zyphra's 1.6B model that predicts DAC tokens at 44.1 kHz from
eSpeak phonemes, multilingual (Polish and English included), Apache 2.0. It clones the
voice of a reference recording through a speaker embedding (no transcript used).

Status: run on CUDA: 5.9 s per take, too slow for the benchmark; word error rate 11% in English
and 28% in Polish on 23 takes each.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.sources import checkout
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "Zyphra/Zonos-v0.1-transformer"
MODEL_REVISION = "9d8331fc49cb5ba8aad2bb56cafd809c66598f4e"
WEIGHTS = "model.safetensors"
CODE_ID = "Zyphra/Zonos"
CODE_REVISION = "bc40d98e1e1ab54fc65c483be127a90e3c7c0645"
LANGUAGES = {"pl": "pl", "en": "en-us"}


@cache
def load_zonos(model_id, revision, checkpoint):
    import sys

    import espeakng_loader
    import torch
    from huggingface_hub import hf_hub_download
    from phonemizer.backend.espeak.wrapper import EspeakWrapper

    # The wheel built from Zonos's repository holds no `zonos.backbone`.
    sys.path.insert(0, checkout(CODE_ID, CODE_REVISION))
    from zonos.model import Zonos
    from zonos.speaker_cloning import SpeakerEmbeddingLDA

    EspeakWrapper.set_library(espeakng_loader.get_library_path())
    EspeakWrapper.set_data_path(espeakng_loader.get_data_path())
    device = "cuda" if torch.cuda.is_available() else "cpu"
    config = hf_hub_download(model_id, "config.json", revision=revision)
    weights = hf_hub_download(model_id, WEIGHTS, revision=revision) if checkpoint is None else checkpoint
    model = Zonos.from_local(config, weights, device)
    # On CUDA the speaker model's mel filters are built from tensors of two devices and fail.
    model.spk_clone_model = SpeakerEmbeddingLDA(device="cpu")
    return model


@cache
def _speaker(model, path):
    import torchaudio

    return model.make_speaker_embedding(*torchaudio.load(path))


def batch_zonos(spec, requests):
    """One audio per request, or the exception that take failed with. `generate` has a
    `batch_size`, but it samples every row from one stream, returns no length per row and
    runs every row until the longest ends (8 takes together need as long as one by one),
    so the takes run in a loop."""
    model = load_zonos(spec["model_id"], spec["revision"], checkpoint_file(spec))
    from zonos.conditioning import make_cond_dict

    settings = dict(max_new_tokens=86 * 30, cfg_scale=2.0, sampling_params=dict(min_p=0.1))
    settings.update(spec.get("inference", {}))

    def generate(request):
        reference = request.voice.reference_audio
        seed_torch(request.seed)
        conditioning = make_cond_dict(
            text=request.text,
            language=LANGUAGES.get(request.language, request.language),
            speaker=None if reference is None else _speaker(model, str(reference)),
            device=model.device,
        )
        codes = model.generate(model.prepare_conditioning(conditioning), progress_bar=False, **settings)
        samples = model.autoencoder.decode(codes).cpu().numpy()
        return take(
            "Zonos",
            samples,
            model.autoencoder.sampling_rate,
            capped=codes.shape[-1] >= settings["max_new_tokens"],
        )

    return each(requests, generate)


def synthesize_zonos(spec, request):
    (audio,) = batch_zonos(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_zonos.batch = batch_zonos
