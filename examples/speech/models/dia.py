"""Dia 1.6B-0626: Nari Labs' 1.6B text-to-dialogue model over Descript Audio Codec codes,
44.1 kHz, English only, no Polish, Apache 2.0. It clones the voice of a reference recording
and its transcript; without a reference each take has a voice of its own.

Status: written from the published API, not run against weights.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import each, seed_torch, take

MODEL_ID = "nari-labs/Dia-1.6B-0626"
MODEL_REVISION = "ef2795fcc29c5abe6ffc91fd33808588b49bbc66"
WEIGHTS = "pytorch_model.bin"
DAC_ID = "descript/descript-audio-codec"
DAC_REVISION = "87c36ee089fed90045a27082677ddac081e73502"
# The codec: 44.1 kHz audio, one frame of codes per 512 samples.
SAMPLE_RATE, FRAME = 44100, 512


@cache
def load_dia(model_id, revision, checkpoint):
    import dac
    import torch
    from dia.model import Dia
    from huggingface_hub import hf_hub_download

    cuda = torch.cuda.is_available()
    model = Dia.from_local(
        hf_hub_download(model_id, "config.json", revision=revision),
        checkpoint or hf_hub_download(model_id, WEIGHTS, revision=revision),
        compute_dtype="float16" if cuda else "float32",
        device=torch.device("cuda" if cuda else "cpu"),
        load_dac=False,
    )
    # The package downloads the codec, unpinned, into `~/.cache/descript`: this is its file in the Hub's cache.
    codec = dac.DAC.load(hf_hub_download(DAC_ID, "weights.pth", revision=DAC_REVISION))
    model.dac_model, model.load_dac = codec.to(model.device).eval(), True
    return model


def batch_dia(spec, requests):
    """One audio per request, or the exception that take failed with. `generate` takes a
    list of texts but samples the whole batch from one random stream, so the takes run in a
    loop, each from its own seed."""
    model = load_dia(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(max_tokens=3072, cfg_scale=4.0, temperature=1.8, top_p=0.90, cfg_filter_top_k=50)
    settings.update(spec.get("inference", {}))
    # `generate` ends a take that many frames before `max_tokens`, counting the prompt's.
    budget = settings["max_tokens"] - max(model.config.delay_pattern) - 1

    def generate(request):
        seed_torch(request.seed)
        voice = request.voice
        if voice.reference_audio is None:
            text, prompt, frames = f"[S1] {request.text}", None, budget
        else:
            prompt = model.load_audio(str(voice.reference_audio))
            text, frames = f"[S1] {voice.reference_text} {request.text}", budget - len(prompt)
        samples = model.generate(text, audio_prompt=prompt, **settings)
        samples = [] if samples is None else samples
        return take("Dia", samples, SAMPLE_RATE, capped=len(samples) >= frames * FRAME)

    return each(requests, generate)


def synthesize_dia(spec, request):
    (audio,) = batch_dia(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_dia.batch = batch_dia
