"""sanoTTS Heart-Nano: a 294K-parameter numpy voice (mel, ConvNeXt, iSTFT with a noise-fed
decoder) distilled from Kokoro's `af_heart`, 24 kHz, English only (no Polish), GPL-3.0.
One fixed voice, no cloning. Its frontend refuses a text of more than 207 phoneme tokens.

Status: run on a CPU (the benchmark node's): 0.2 s per take, 5.7% word error rate on 30 of its
34 built-in takes, the numbers and dates texts; the 250- and 500-character texts are refused
(258 and 486 tokens).
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.sanotts_amy import synthesizer
from examples.speech.models.takes import each, take

MODEL_ID = "ampixa/sanoTTS"
MODEL_REVISION = "4a8194aa1dd958033ee449b3ad30c37e536b216e"
PACKAGE = "heartnano"
WEIGHTS = "model_q8.bin"


@cache
def load_sanotts_heart_nano(model_id, revision, checkpoint):
    weights = {"dec": checkpoint, "dec_bytes": None, "dec_sha256": None}
    return synthesizer(model_id, revision, PACKAGE, "meta.json", None if checkpoint is None else weights)


def batch_sanotts_heart_nano(spec, requests):
    """One audio per request, or the exception that take failed with. sanoTTS renders one
    text per call, so the takes run in a loop. `Synthesizer.synthesize` fixes the decoder's
    noise seed, so each take phonemizes as it does and renders the ids with its own seed.
    The length is the predicted durations: there is no cap."""
    model = load_sanotts_heart_nano(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(duration_length_scale=None)
    settings.update(spec.get("inference", {}))

    def generate(request):
        from sanotts import nano_g2p

        ids, _ = nano_g2p.phonemize(request.text, vocabulary=model._vocabulary, max_tokens=model._max_tokens)
        result = model.synthesize_ids(ids, seed=request.seed, **settings)
        return take("sanoTTS Heart-Nano", result.audio, result.sample_rate)

    return each(requests, generate)


def synthesize_sanotts_heart_nano(spec, request):
    (audio,) = batch_sanotts_heart_nano(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_sanotts_heart_nano.batch = batch_sanotts_heart_nano
