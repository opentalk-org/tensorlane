"""OuteTTS 1.0 1B: OuteAI's Llama 3.2 1B speech model over a 24 kHz DAC codec, 12 languages
with much training data (English among them) and 11 with moderate (Polish among them),
CC-BY-NC-SA 4.0 over the Llama 3.2 licence. It clones the voice of a reference recording, which
Whisper transcribes (the given transcript is not used); without a reference it speaks in the
preset voice `voice.parameters["voice"]` names ("en-female-1-neutral" when it names none).

Status: run against the weights on CUDA (bfloat16, the package's Transformers backend), 8
takes: word error rate 1.3% in English and 9% in Polish, but a take needs 3.3 times its
audio's length (24 s for 7 s of speech), and each new reference 7.5 s more for Whisper: about
155 minutes for the benchmark's 374 takes. The package's batched backends (vLLM, EXL2) and
llama.cpp were not tried.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "OuteAI/Llama-OuteTTS-1.0-1B"
MODEL_REVISION = "f445d0d301c7fc9e47fd545eb9f9d2912afe7a77"
WEIGHTS = "model.safetensors"
CODEC_ID = "ibm-research/DAC.speech.v1.0"
CODEC_REVISION = "1ea7f64cd0678415e2d8c32d67b190722cb9b149"
CODEC_WEIGHTS = "weights_24khz_1.5kbps_v1.0.pth"
WHISPER = "turbo"


@cache
def load_outetts(model_id, revision, checkpoint):
    import outetts
    import torch
    from huggingface_hub import hf_hub_download, snapshot_download

    device = "cuda" if torch.cuda.is_available() else "cpu"
    path = snapshot_download(model_id, revision=revision)
    interface = outetts.Interface(
        outetts.ModelConfig(
            model_path=path,
            tokenizer_path=path,
            interface_version=outetts.InterfaceVersion.V3,
            backend=outetts.Backend.HF,
            device=device,
            dtype=torch.bfloat16 if device == "cuda" else torch.float32,
            audio_codec_path=hf_hub_download(CODEC_ID, CODEC_WEIGHTS, revision=CODEC_REVISION),
        )
    )
    if checkpoint is not None:
        from safetensors.torch import load_file

        interface.model.model.load_state_dict(load_file(checkpoint))
    return interface


@cache
def _speaker(model_id, revision, checkpoint, reference, preset):
    interface = load_outetts(model_id, revision, checkpoint)
    if reference is None:
        return interface.load_default_speaker(preset)
    return interface.create_speaker(reference, whisper_model=_whisper())


@cache
def _whisper():
    """Whisper's weights, kept with the Hub's files where the package would use
    `~/.cache/whisper`; a recording is read without the ffmpeg program Whisper runs."""
    import os

    import librosa
    import whisper
    from huggingface_hub import constants

    whisper.audio.load_audio = lambda path, sr=16000: librosa.load(path, sr=sr, mono=True)[0]
    return whisper._download(whisper._MODELS[WHISPER], os.path.join(constants.HF_HOME, "whisper"), False)


def batch_outetts(spec, requests):
    """One audio per request, or the exception that take failed with. The transformers
    backend generates one text per call, so the takes run in a loop."""
    import outetts

    model = spec["model_id"], spec["revision"], checkpoint_file(spec)
    interface = load_outetts(*model)
    settings = dict(temperature=0.4, repetition_penalty=1.1, top_k=40, top_p=0.9, min_p=0.05, max_length=8192)
    settings.update(spec.get("inference", {}))
    max_length = settings.pop("max_length")

    def generate(request):
        reference = request.voice.reference_audio
        preset = request.voice.parameters.get("voice", "en-female-1-neutral")
        speaker = _speaker(*model, None if reference is None else str(reference), preset)
        seed_torch(request.seed)
        # Each chunk of a text stops at `max_length` tokens without saying so: the cap cannot be observed.
        output = interface.generate(
            outetts.GenerationConfig(
                text=request.text,
                speaker=speaker,
                generation_type=outetts.GenerationType.CHUNKED,
                sampler_config=outetts.SamplerConfig(**settings),
                max_length=max_length,
            )
        )
        return take("OuteTTS", output.audio.flatten().float().cpu().numpy(), output.sr)

    return each(requests, generate)


def synthesize_outetts(spec, request):
    (audio,) = batch_outetts(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_outetts.batch = batch_outetts
