"""Echo-TTS: Jordan Darefsky's 2.8B diffusion transformer over Fish S1-DAC latents, 44.1 kHz,
up to 30 s per take, English only, no Polish, CC-BY-NC-SA 4.0. It clones the voice of a
reference recording (no transcript used); without one each take has a voice of its own.

Status: run on CUDA (RTX 5090): 2.1 s per take, whatever the length of the text.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.sources import checkout
from examples.speech.models.takes import each, take

MODEL_ID = "jordand/echo-tts-base"
MODEL_REVISION = "06731f67000241d55cff6b0a961f22f5f151f24f"
WEIGHTS = "pytorch_model.safetensors"
CODEC = ("jordand/fish-s1-dac-min", "18b770e5b62b1a58ebd7423401a937cc063d8729")
CODE = ("jordandare/echo-tts", "2ed95fce62d33bf7b56f835fd9ec0f0b6fb9155e")
# The codec: 44.1 kHz audio, one latent per 2048 samples.
SAMPLE_RATE, LATENT = 44100, 2048


@cache
def load_echo(model_id, revision, checkpoint):
    """The inference module, the model, its autoencoder and its PCA state."""
    import sys
    import types

    import torch
    from huggingface_hub import hf_hub_download

    # `inference` imports torchcodec for its `load_audio` only, and torchcodec needs FFmpeg's
    # libraries; `reference` below reads the recording with soundfile.
    decoders = types.ModuleType("torchcodec.decoders")
    decoders.AudioDecoder = None
    sys.modules.setdefault("torchcodec", types.ModuleType("torchcodec"))
    sys.modules.setdefault("torchcodec.decoders", decoders)
    sys.path.insert(0, checkout(*CODE))
    import inference

    def download(repository, name, token=None):
        if checkpoint is not None and (repository, name) == (model_id, WEIGHTS):
            return checkpoint
        return hf_hub_download(
            repository, name, revision={model_id: revision, CODEC[0]: CODEC[1]}[repository]
        )

    # The module's loaders download the newest revision: they get this pinned download.
    inference.hf_hub_download = download
    cuda = torch.cuda.is_available()
    device, dtype = ("cuda", torch.bfloat16) if cuda else ("cpu", torch.float32)
    model = inference.load_model_from_hf(model_id, device=device, dtype=dtype, delete_blockwise_modules=True)
    autoencoder = inference.load_fish_ae_from_hf(CODEC[0], device=device)
    return inference, model, autoencoder, inference.load_pca_state_from_hf(model_id, device=device)


@cache
def reference(path):
    """A reference recording as `inference.load_audio` returns it: mono, 44.1 kHz, at most
    300 s, peak 1 or less."""
    import soundfile
    import torch
    import torchaudio

    samples, rate = soundfile.read(
        path, dtype="float32", always_2d=True, frames=300 * soundfile.info(path).samplerate
    )
    audio = torchaudio.functional.resample(
        torch.from_numpy(samples).mean(dim=1).unsqueeze(0), rate, SAMPLE_RATE
    )
    return audio / torch.maximum(audio.abs().max(), torch.tensor(1.0))


def batch_echo(spec, requests):
    """One audio per request, or the exception that take failed with. `sample_pipeline`
    takes one prompt per call, so the takes run in a loop."""
    from functools import partial

    inference, model, autoencoder, pca = load_echo(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(
        num_steps=40,
        cfg_scale_text=3.0,
        cfg_scale_speaker=8.0,
        cfg_min_t=0.5,
        cfg_max_t=1.0,
        truncation_factor=None,
        rescale_k=None,
        rescale_sigma=None,
        speaker_kv_scale=None,
        speaker_kv_max_layers=None,
        speaker_kv_min_t=None,
        sequence_length=640,
    )
    settings.update(spec.get("inference", {}))
    sample = partial(inference.sample_euler_cfg_independent_guidances, **settings)

    def generate(request):
        recording = request.voice.reference_audio
        samples, _ = inference.sample_pipeline(
            model,
            autoencoder,
            pca,
            sample,
            text_prompt=request.text,
            speaker_audio=None if recording is None else reference(str(recording)),
            rng_seed=request.seed,
        )
        samples = samples.reshape(-1).cpu().numpy()
        # A take that fills its `sequence_length` latents never came to the silence that ends one.
        return take(
            "Echo-TTS", samples, SAMPLE_RATE, capped=samples.size >= settings["sequence_length"] * LATENT
        )

    return each(requests, generate)


def synthesize_echo(spec, request):
    (audio,) = batch_echo(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_echo.batch = batch_echo
