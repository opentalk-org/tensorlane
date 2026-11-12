"""MARS5-TTS: CAMB.AI's 1.2B English model (an autoregressive codec LM and a diffusion
refiner over Encodec codes), no Polish, AGPL-3.0. It clones the voice of a reference
recording, with its transcript (deep clone) or without (shallow clone).

Status: run on CUDA (RTX 5090), too slow for the benchmark: 48 s per take on 16 takes
(about 109 min for the 136), 15.7 GB of GPU memory; word error rate 43–67% on 15 takes. The
refiner takes most of it: 200 steps of two float32 passes over the reference twice and
the take (29 s for one word after a 14 s reference).
"""

import logging
from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.sources import checkout
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "Camb-ai/mars5-tts"
MODEL_REVISION = "010cda8c524b55ccaabb34ac3711a16ad8830d03"
WEIGHTS = "mars5_ar.safetensors"
SOURCE, SOURCE_COMMIT = "Camb-ai/MARS5-TTS", "84697c8673d6277d329381acfd796114b02d531f"


@cache
def load_mars5(model_id, revision, checkpoint):
    """The model and its `InferenceConfig` class, from the inference code on GitHub: the copy
    in the weights repository cannot load its own tokenizers."""
    import sys

    import numpy as np
    import torch

    sys.path.insert(0, checkout(SOURCE, SOURCE_COMMIT))
    import mars5.trim
    from inference import InferenceConfig, Mars5TTS

    # The source's copy of NumPy 1's `as_strided` calls `np.array(copy=False)`, which NumPy 2 refuses.
    mars5.trim.as_strided = np.lib.stride_tricks.as_strided
    device = "cuda" if torch.cuda.is_available() else "cpu"
    model = Mars5TTS.from_pretrained(model_id, revision=revision, device=device)
    if checkpoint is not None:
        from safetensors.torch import load_file

        model.codeclm.load_state_dict(load_file(checkpoint))
    return model, InferenceConfig


def batch_mars5(spec, requests):
    """One audio per request, or the exception that take failed with. `tts` generates one
    utterance per call, so the takes run in a loop."""
    model, config = load_mars5(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(temperature=0.7, top_k=200, top_p=0.2, freq_penalty=3, presence_penalty=0.4)
    settings.update(spec.get("inference", {}))

    def generate(request):
        seed_torch(request.seed)
        transcript = request.voice.reference_text
        capped = _Capped()
        logging.getLogger().addFilter(capped)
        try:
            _, wav = model.tts(
                request.text,
                _reference(str(request.voice.reference_audio), model.sr),
                transcript,
                cfg=config(**{"deep_clone": transcript is not None, **settings}),
            )
        finally:
            logging.getLogger().removeFilter(capped)
        return take("MARS5", wav.cpu().numpy(), model.sr, capped=capped.seen)

    return _takes(each(requests, generate))


def _takes(outputs):
    """The outputs, unless the device failed, which is not a take's failure."""
    for output in outputs:
        if isinstance(output, Exception) and "cuda" in str(output).lower():
            raise output
    return outputs


class _Capped(logging.Filter):
    """Sees the warning `tts` logs when a take used its whole budget of 2000 tokens (the
    reference's, in a deep clone, and the take's): the one sign it leaves of the cap."""

    seen = False

    def filter(self, record):
        self.seen |= str(record.msg).startswith("[autoregressive generation]")
        return True


@cache
def _reference(path, sample_rate):
    import librosa
    import torch

    samples, _ = librosa.load(path, sr=sample_rate, mono=True)
    return torch.from_numpy(samples)


def synthesize_mars5(spec, request):
    (audio,) = batch_mars5(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_mars5.batch = batch_mars5
