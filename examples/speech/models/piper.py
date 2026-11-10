"""Piper: VITS voices exported to ONNX, one 63 MB file per voice (about 16M parameters at
float32; no count is published), voices in 35 languages with Polish and English among
them, GPL-3.0 code, a licence per voice. Fixed voices, no cloning.

Status: written from the published API, not run against weights.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, take

MODEL_ID = "rhasspy/piper-voices"
MODEL_REVISION = "cf910fb59f1d79ab3b625a63993a108751c6c25d"
VOICES = {"pl": "pl_PL-gosia-medium", "en": "en_US-lessac-medium"}


@cache
def load_piper(model_id, revision, checkpoint):
    """The voice per voice code. A checkpoint is the `.onnx` file of every voice asked for."""
    import onnxruntime
    from huggingface_hub import hf_hub_download
    from piper import PiperVoice

    cuda = "CUDAExecutionProvider" in onnxruntime.get_available_providers()

    @cache
    def voice(code):
        locale, name, quality = code.split("-")
        folder = f"{locale.split('_')[0]}/{locale}/{name}/{quality}"
        config = hf_hub_download(model_id, f"{folder}/{code}.onnx.json", revision=revision)
        weights = checkpoint or hf_hub_download(model_id, f"{folder}/{code}.onnx", revision=revision)
        return PiperVoice.load(weights, config_path=config, use_cuda=cuda)

    return voice


def batch_piper(spec, requests):
    """One audio per request, or the exception that take failed with. Piper synthesizes one
    text per call, so the takes run in a loop. Its API takes no seed: the noise is drawn
    inside the ONNX graph, so a take does not follow its seed. The length is the predicted
    durations: there is no cap."""
    from piper import SynthesisConfig

    voices = load_piper(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(length_scale=None, noise_scale=None, noise_w_scale=None)
    settings.update(spec.get("inference", {}))

    def generate(request):
        import numpy as np

        voice = voices(request.voice.parameters.get("voice", VOICES[request.language]))
        chunks = [
            chunk.audio_float_array for chunk in voice.synthesize(request.text, SynthesisConfig(**settings))
        ]
        return take("Piper", np.concatenate(chunks) if chunks else [], voice.config.sample_rate)

    return each(requests, generate)


def synthesize_piper(spec, request):
    (audio,) = batch_piper(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_piper.batch = batch_piper
