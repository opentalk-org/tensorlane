"""Dia 1.6B-0626: Nari Labs' 1.6B text-to-dialogue model over Descript Audio Codec codes,
44.1 kHz, English only, no Polish, Apache 2.0. It clones the voice of a reference recording
and its transcript; without a reference each take has a voice of its own.

Status: run on CUDA in float16, in batches of 8 takes.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import take

MODEL_ID = "nari-labs/Dia-1.6B-0626"
MODEL_REVISION = "ef2795fcc29c5abe6ffc91fd33808588b49bbc66"
WEIGHTS = "pytorch_model.bin"
DAC_ID = "descript/descript-audio-codec"
DAC_REVISION = "87c36ee089fed90045a27082677ddac081e73502"
# The codec: 44.1 kHz audio, one frame of codes per 512 samples.
SAMPLE_RATE, FRAME = 44100, 512
# Takes generated together; each holds a cache of `max_tokens` frames for its two guidance rows.
ROWS = 8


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
    # The package downloads the codec, unpinned, into `~/.cache/descript`: this is the same file in the Hub's cache.
    codec = dac.DAC.load(hf_hub_download(DAC_ID, "weights.pth", revision=DAC_REVISION))
    model.dac_model, model.load_dac = codec.to(model.device).eval(), True
    return model


@cache
def _reference(model_id, revision, checkpoint, path):
    """The codec's codes of a reference recording, encoded once per file. `load_audio`
    reads through torchaudio, which picks its reader by the file's suffix; a reference
    has none."""
    import soundfile
    import torch
    import torchaudio

    model = load_dia(model_id, revision, checkpoint)
    samples, rate = soundfile.read(path, dtype="float32", always_2d=True)
    audio = torch.from_numpy(samples.mean(axis=1))[None]
    return model._encode(torchaudio.functional.resample(audio, rate, SAMPLE_RATE).to(model.device))


def batch_dia(spec, requests):
    """One audio per request, or the exception that take failed with. The takes generate in
    padded batches of `ROWS`, each take sampling from its own seed."""
    from unittest.mock import patch

    import torch
    from dia.state import KVCache

    key = spec["model_id"], spec["revision"], checkpoint_file(spec)
    model = load_dia(*key)
    settings = dict(max_tokens=3072, cfg_scale=4.0, temperature=1.8, top_p=0.90, cfg_filter_top_k=50)
    settings.update(spec.get("inference", {}))
    # `generate` ends a take that many frames before `max_tokens`, counting the prompt's.
    budget = settings["max_tokens"] - max(model.config.delay_pattern) - 1
    requests = list(requests)
    prepare = model._prepare_generation

    def prepared(*arguments, **options):
        state, output = prepare(*arguments, **options)
        state.casual_attn_mask = _Unmasked()
        return state, output

    def generate(group):
        texts, prompts = [], []
        for request in group:
            voice = request.voice
            if voice.reference_audio is None:
                texts.append(f"[S1] {request.text}")
                prompts.append(None)
            else:
                texts.append(f"[S1] {voice.reference_text} {request.text}")
                prompts.append(_reference(*key, str(voice.reference_audio)))
        frames = [0 if prompt is None else len(prompt) for prompt in prompts]
        sampler = _sampler(
            [request.seed for request in group],
            [count - min(frames) for count in frames],
            settings["max_tokens"],
            model.config.decoder_config.num_channels,
            model.device,
        )
        with (
            patch.object(torch, "multinomial", sampler),
            patch.object(KVCache, "update", _written),
            patch.object(model, "_prepare_generation", prepared),
        ):
            made = model.generate(texts, audio_prompt=prompts, **settings)
        made = made if isinstance(made, list) else [made]
        return [
            take(
                "Dia",
                [] if samples is None else samples,
                SAMPLE_RATE,
                capped=samples is not None and len(samples) >= (budget - count) * FRAME,
            )
            for samples, count in zip(made, frames, strict=True)
        ]

    def run(group):
        try:
            return generate([requests[at] for at in group])
        except Exception as error:
            if "cuda" in str(error).lower():
                # The device failed, not the take: every later call in this process fails too.
                raise
            # A batch fails as a whole: its takes run again one by one, and each keeps its own failure.
            return [error] if len(group) == 1 else [audio for at in group for audio in run([at])]

    outputs = [None] * len(requests)
    # Texts of similar length decode together: a group runs until its longest take ends.
    rows = sorted(range(len(requests)), key=lambda at: len(requests[at].text))
    for group in (rows[at : at + ROWS] for at in range(0, len(rows), ROWS)):
        for at, audio in zip(group, run(group), strict=True):
            outputs[at] = audio
    return outputs


def _written(cache, keys, values, current_idx):
    """`KVCache.update` that returns the frames written so far. The package's returns all
    `max_tokens` frames with a mask over the unwritten ones, and every step then reads the
    whole cache: 8 long takes together need 93 s that way and 45 s this way."""
    end = int(current_idx) + 1
    cache.k[:, :, end - 1 : end], cache.v[:, :, end - 1 : end] = keys, values
    return cache.k[:, :, :end], cache.v[:, :, :end]


class _Unmasked:
    """The decoder's causal mask for a step whose cache holds written frames only: none."""

    def __getitem__(self, step):
        return None


def _sampler(seeds, waits, steps, channels, device):
    """`torch.multinomial` for a batch whose rows each draw from the stream of their own
    seed. A row with a longer prompt starts sampling `waits` steps after the batch's first
    step, so a take's draws do not depend on its batch."""
    import torch

    uniform = torch.stack(
        [
            torch.rand(
                (steps, channels),
                dtype=torch.float64,
                device=device,
                generator=torch.Generator(device).manual_seed(seed),
            )
            for seed in seeds
        ]
    )
    rows, waits = torch.arange(len(seeds), device=device), torch.tensor(waits, device=device)
    step = iter(range(steps))

    def multinomial(probabilities, num_samples):
        cumulative = probabilities.double().cumsum(dim=-1)
        drawn = uniform[rows, (next(step) - waits).clamp(min=0)].reshape(-1, 1)
        chosen = torch.searchsorted(cumulative, drawn * cumulative[:, -1:], right=True)
        return chosen.clamp(max=probabilities.shape[-1] - 1)

    return multinomial


def synthesize_dia(spec, request):
    (audio,) = batch_dia(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_dia.batch = batch_dia
