"""StyleTTS 2 (LibriTTS): a ~148M style-diffusion model with a HiFi-GAN decoder, 24 kHz,
English only (no Polish), MIT. It clones the voice of a reference recording (no transcript
used); without one the package speaks with its own LibriVox reference.

Status: run on CUDA: 0.43 s per take, 0% word error rate on 8 takes. The package fetches its
aligner, pitch extractor and PL-BERT from the code repository's `main`, which is not pinned.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "yl4579/StyleTTS2-LibriTTS"
MODEL_REVISION = "3aa7ba7f8f275ec13dce21682a61494c35089e2a"
WEIGHTS = "Models/LibriTTS/epochs_2nd_00020.pth"
SAMPLE_RATE = 24000


@cache
def load_styletts2(model_id, revision, checkpoint):
    from functools import partial
    from unittest.mock import patch

    import torch
    from huggingface_hub import hf_hub_download
    from styletts2.tts import StyleTTS2

    config = hf_hub_download(model_id, "Models/LibriTTS/config.yml", revision=revision)
    weights = checkpoint or hf_hub_download(model_id, WEIGHTS, revision=revision)
    # The package's checkpoints are pickles of more than tensors, loaded with `torch.load`'s default.
    with patch.object(torch, "load", partial(torch.load, weights_only=False)):
        return StyleTTS2(model_checkpoint_path=weights, config_path=config)


def batch_styletts2(spec, requests):
    """One audio per request, or the exception that take failed with. StyleTTS 2 synthesizes
    one text per call, so the takes run in a loop."""
    model = load_styletts2(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(alpha=0.3, beta=0.7, diffusion_steps=5, embedding_scale=1)
    settings.update(spec.get("inference", {}))

    def generate(request):
        seed_torch(request.seed)
        reference = request.voice.reference_audio
        samples = model.inference(
            request.text, target_voice_path=None if reference is None else str(reference), **settings
        )
        # A duration predictor sets the length: there is no generation cap to reach.
        return take("StyleTTS 2", samples, SAMPLE_RATE)

    return each(requests, generate)


def synthesize_styletts2(spec, request):
    (audio,) = batch_styletts2(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_styletts2.batch = batch_styletts2
