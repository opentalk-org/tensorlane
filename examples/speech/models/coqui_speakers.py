"""Coqui XTTS-v2 in its studio speakers: the 58 named voices of `speakers_xtts.pth`, each the
conditioning XTTS computes from a reference recording, stored. A take names one as
`voice.parameters["voice"]` ("Ana Florence"); a speaker reads any of the model's languages.
The model, its settings and the batched generation are those of `coqui.py`.

Status: run against the weights on CUDA, Polish and English: Ana Florence, Claribel Dervla
and Andrew Chipper, 204 takes in batches of 16 in 125 s, 60 s of it the first call (the load
and 16 takes), 0.35 s per take after it, under 6 GB of GPU memory. Word error rate 3.6% in
English and 6.6% in Polish. Median pitch 168, 144 and 229 Hz, as through XTTS's `inference`:
Andrew Chipper is not a low voice.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.coqui import (
    MODEL_ID,
    MODEL_REVISION,
    ROWS,
    SENTENCE_SEED,
    _failure,
    _latents,
    _prefixes,
    load_coqui,
)
from examples.speech.models.takes import take

__all__ = ["MODEL_ID", "MODEL_REVISION", "batch_coqui_speakers", "synthesize_coqui_speakers"]

SPEAKERS = "speakers_xtts.pth"


@cache
def _speakers(model_id, revision):
    """Per speaker's name its `gpt_cond_latent`, [1, 32, 1024], and `speaker_embedding`, [1, 512, 1]."""
    import torch
    from huggingface_hub import hf_hub_download

    return torch.load(
        hf_hub_download(model_id, SPEAKERS, revision=revision), map_location="cpu", weights_only=True
    )


def batch_coqui_speakers(spec, requests):
    """One audio per request, or the exception that take failed with: `batch_coqui` with
    the speaker's stored conditioning in place of a reference recording's."""
    import torch

    model = load_coqui(spec["model_id"], spec["revision"], checkpoint_file(spec))
    speakers = _speakers(spec["model_id"], spec["revision"])
    settings = dict(temperature=0.75, repetition_penalty=5.0, top_k=50, top_p=0.85)
    settings.update(spec.get("inference", {}))
    requests = list(requests)
    outputs = [None] * len(requests)
    # Per sentence: its take, its place in the take, the voice and the embeddings the GPT starts from.
    sentences = []
    for at, request in enumerate(requests):
        try:
            name = request.voice.parameters.get("voice")
            if name not in speakers:
                raise ValueError(f"XTTS-v2 has no speaker named {name!r}")
            speaker = speakers[name]
            with torch.inference_mode():
                sentences += [
                    (at, index, speaker["speaker_embedding"], prefix)
                    for index, prefix in enumerate(
                        _prefixes(model, request.text, request.language, speaker["gpt_cond_latent"])
                    )
                ]
        except Exception as error:
            outputs[at] = _failure(error)
    # Sentences of similar length run together: a group's cache is as long as its longest.
    sentences.sort(key=lambda sentence: len(sentence[3]))
    waves = {}
    for group in (sentences[at : at + ROWS] for at in range(0, len(sentences), ROWS)):
        try:
            made = _latents(
                model.gpt,
                [prefix for _, _, _, prefix in group],
                [requests[at].seed + SENTENCE_SEED * index for at, index, _, _ in group],
                **settings,
            )
            with torch.inference_mode():
                for (at, index, speaker, _), latents in zip(group, made, strict=True):
                    waves[at, index] = (
                        None
                        if latents is None
                        else model.hifigan_decoder(latents[None], g=speaker.to(latents.device)).flatten()
                    )
        except Exception as error:
            for at, _, _, _ in group:
                outputs[at] = _failure(error)
    for at in range(len(requests)):
        if outputs[at] is None:
            parts = [waves[key] for key in sorted(waves) if key[0] == at]
            capped = any(part is None for part in parts)
            samples = () if capped or not parts else torch.cat(parts).cpu().numpy()
            outputs[at] = take("XTTS-v2", samples, model.config.audio.output_sample_rate, capped=capped)
    return outputs


def synthesize_coqui_speakers(spec, request):
    (audio,) = batch_coqui_speakers(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_coqui_speakers.batch = batch_coqui_speakers
