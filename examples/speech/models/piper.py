"""Piper: VITS voices exported to ONNX, one 63 MB file per voice (about 16M parameters at
float32; no count is published), voices in 35 languages with Polish and English among
them, GPL-3.0 code, a licence per voice. Fixed voices, no cloning.

Status: run on CPU with three English and three Polish voices: 204 takes in calls of 16 in
430 s (2.1 s per take, most of it the session each take creates), none failed; word error
rate 3.3% in English and 9.7% in Polish.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import take

MODEL_ID = "rhasspy/piper-voices"
MODEL_REVISION = "cf910fb59f1d79ab3b625a63993a108751c6c25d"
VOICES = {"pl": "pl_PL-gosia-medium", "en": "en_US-lessac-medium"}
# Takes generated side by side.
ROWS = 16


@cache
def load_piper(model_id, revision, checkpoint):
    """The weights file and the configuration per voice code, and the lock for the global
    seed of ONNX Runtime. A checkpoint is the `.onnx` file of every voice asked for."""
    import json
    import threading
    from pathlib import Path

    from huggingface_hub import hf_hub_download
    from piper.config import PiperConfig

    @cache
    def voice(code):
        locale, name, quality = code.split("-")
        folder = f"{locale.split('_')[0]}/{locale}/{name}/{quality}"
        config = hf_hub_download(model_id, f"{folder}/{code}.onnx.json", revision=revision)
        weights = checkpoint or hf_hub_download(model_id, f"{folder}/{code}.onnx", revision=revision)
        return weights, PiperConfig.from_dict(json.loads(Path(config).read_text()))

    return voice, threading.Lock()


def batch_piper(spec, requests):
    """One audio per request, or the exception that take failed with. Piper synthesizes one
    text per call: the takes of a call run side by side, one thread each. The noise is drawn
    inside the ONNX graph by generators that a session seeds from ONNX Runtime's global seed
    when it is created, so each take creates its session under its own seed. The length is
    the predicted durations: there is no cap."""
    from concurrent.futures import ThreadPoolExecutor

    import numpy as np
    import onnxruntime
    from piper import PiperVoice, SynthesisConfig

    voices, seeding = load_piper(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(length_scale=None, noise_scale=None, noise_w_scale=None)
    settings.update(spec.get("inference", {}))
    options = onnxruntime.SessionOptions()
    options.intra_op_num_threads = options.inter_op_num_threads = 1

    def generate(request):
        try:
            weights, config = voices(request.voice.parameters.get("voice", VOICES[request.language]))
            with seeding:
                onnxruntime.set_seed(request.seed)
                session = onnxruntime.InferenceSession(
                    weights, sess_options=options, providers=["CPUExecutionProvider"]
                )
            voice = PiperVoice(session=session, config=config)
            chunks = [
                chunk.audio_float_array
                for chunk in voice.synthesize(request.text, SynthesisConfig(**settings))
            ]
        except Exception as error:
            return error
        return take("Piper", np.concatenate(chunks) if chunks else [], config.sample_rate)

    with ThreadPoolExecutor(ROWS) as pool:
        return list(pool.map(generate, requests))


def synthesize_piper(spec, request):
    (audio,) = batch_piper(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_piper.batch = batch_piper
