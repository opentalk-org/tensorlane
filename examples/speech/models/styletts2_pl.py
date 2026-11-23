"""StyleTTS 2 Polish: the owner's multi-speaker StyleTTS 2 checkpoint (160M) with an iSTFTNet
decoder, 24 kHz, Polish only. It clones the voice of a reference recording (no transcript
used). There are no published weights: the checkpoint is `spec["checkpoint"]`, a file with
the model's `config`, the state dicts of its parts under `net` and the training
`runtime_config`. The modules are those of yl4579/StyleTTS2 at a pinned commit, built from
the checkpoint's `config`; inference follows that repository's `Demo/Inference_LibriTTS.ipynb`.

Status: run on CUDA (RTX 5090), Polish: 0.21 s per take after a first take of 10 s, 1.5 GB of
GPU memory. By the benchmark's ASR the 238 Polish takes have a word error rate of 7.6%, 4.3%
without the numbers and dates texts; a final "ą" is heard as "o".
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.sources import checkout
from examples.speech.models.takes import each, seed_torch, take

CODE = ("yl4579/StyleTTS2", "5cedc71c333f8d8b8551ca59378bdcc7af4c9529")
# The parts inference runs; `build_model` also makes the discriminators of training.
PARTS = (
    "bert",
    "bert_encoder",
    "predictor",
    "decoder",
    "text_encoder",
    "diffusion",
    "style_encoder",
    "predictor_encoder",
)
# The checkpoint stores the iSTFT window, which the repository's decoder keeps as an attribute.
WINDOW = "generator.stft.window"
# The checkpoint reads espeak's tie bar where the repository's symbol table ends with 'ᵻ': of
# the 178 tokens only that one shortens the affricates it joins (the others lengthen them).
TIE, TIE_SLOT = "\u0361", "ᵻ"
# `meldataset.py` normalizes log mels with these.
MEL_MEAN, MEL_STD = -4, 4
# The repository's trailing cut: "weird pulse at the end of the model".
TAIL = 100
# The punctuation of the symbol table, which the phonemizer keeps.
MARKS = ';:,.!?¡¿—…"«»“”'
SENTENCE = r"[^.!?…]+[.!?…]*"
# The weight of the previous sentence's style in the next one's (`t` of `LFinference`).
BLEND = 0.7


@cache
def load_styletts2_pl(checkpoint):
    if checkpoint is None:
        raise ValueError("StyleTTS 2 Polish has no published weights: the take needs a checkpoint file")
    import sys
    from types import SimpleNamespace

    import espeakng_loader
    import torch
    import torchaudio
    from munch import munchify
    from phonemizer.backend import EspeakBackend
    from phonemizer.backend.espeak.wrapper import EspeakWrapper
    from transformers import AlbertConfig

    sys.path.insert(0, checkout(*CODE))
    from Modules.diffusion.sampler import ADPM2Sampler, DiffusionSampler, KarrasSchedule
    from text_utils import symbols
    from Utils.PLBERT.util import CustomAlbert

    from models import build_model

    saved = torch.load(checkpoint, map_location="cpu", weights_only=True)
    config, states = saved["config"], dict(saved["net"])
    if set(states) != set(PARTS):
        raise ValueError(f"Checkpoint parts differ: {sorted(states)}")
    if config["decoder"]["type"] != "istftnet" or not config["multispeaker"]:
        raise ValueError("StyleTTS 2 Polish runs a multi-speaker model with an iSTFTNet decoder")
    # `build_model` sizes the training discriminator from `slm`, which only the training config holds.
    args = munchify(config | {"slm": saved["runtime_config"]["model_params"]["slm"]})
    parts = build_model(args, None, None, CustomAlbert(AlbertConfig(**config["plbert_config"])))
    decoder = dict(states["decoder"])
    if not torch.equal(decoder.pop(WINDOW), parts.decoder.generator.stft.window):
        raise ValueError("Checkpoint iSTFT window differs from the decoder's")
    states["decoder"] = decoder
    device = "cuda" if torch.cuda.is_available() else "cpu"
    for name in PARTS:
        parts[name].load_state_dict(states[name], strict=True)
        parts[name].to(device).eval().requires_grad_(False)
    preprocess = config["preprocess"]
    EspeakWrapper.set_library(espeakng_loader.get_library_path())
    EspeakWrapper.set_data_path(espeakng_loader.get_data_path())
    return SimpleNamespace(
        parts=parts,
        device=device,
        tokens={TIE if symbol == TIE_SLOT else symbol: i for i, symbol in enumerate(symbols)},
        positions=config["plbert_config"]["max_position_embeddings"],
        style_dim=config["style_dim"],
        sample_rate=preprocess["sr"],
        # As `meldataset.py` builds it: the mel scale of torchaudio's default sample rate.
        to_mel=torchaudio.transforms.MelSpectrogram(
            n_mels=config["n_mels"],
            n_fft=preprocess["n_fft"],
            win_length=preprocess["win_length"],
            hop_length=preprocess["hop_length"],
        ),
        phonemizer=EspeakBackend(
            "pl", preserve_punctuation=True, with_stress=True, tie=True, language_switch="remove-flags"
        ),
        sampler=DiffusionSampler(
            parts.diffusion.diffusion,
            sampler=ADPM2Sampler(),
            sigma_schedule=KarrasSchedule(sigma_min=0.0001, sigma_max=3.0, rho=9.0),
            clamp=False,
        ),
        styles={},
    )


def _tokens(model, sentence):
    """The token ids of one sentence: the IPA of `espeak-ng -v pl --ipa --tie` with the
    sentence's punctuation, every mark a word of its own as NLTK's `word_tokenize` leaves it
    in the repository's inference. As its `TextCleaner`, a character outside the symbol
    table has no token."""
    import re

    phonemes = model.phonemizer.phonemize([sentence.strip()])[0]
    words = re.findall(rf"\.\.+|[{MARKS}]|[^\s{MARKS}]+", phonemes)
    return [0] + [model.tokens[c] for c in " ".join(words) if c in model.tokens]


def batch_styletts2_pl(spec, requests):
    """One audio per request, or the exception that take failed with. The repository's
    inference synthesizes one text per call, so the takes run in a loop. A take is spoken
    sentence by sentence, each in a style blended with the one before it (the repository's
    long-form inference)."""
    import re

    import numpy as np
    import torch

    from examples.speech.benchmark.types import GenerationLimitError

    model = load_styletts2_pl(checkpoint_file(spec))
    settings = dict(alpha=0.3, beta=0.7, diffusion_steps=5, embedding_scale=1)
    settings.update(spec.get("inference", {}))

    def generate(request):
        if request.language != "pl":
            raise ValueError(f"StyleTTS 2 Polish speaks Polish, not {request.language!r}")
        if request.voice.reference_audio is None:
            raise ValueError("StyleTTS 2 Polish needs a reference recording")
        sentences = [_tokens(model, sentence) for sentence in re.findall(SENTENCE, request.text)]
        sentences = [tokens for tokens in sentences if len(tokens) > 1]
        longest = max(map(len, sentences), default=0)
        if longest > model.positions:
            return GenerationLimitError(
                f"StyleTTS 2 Polish reads at most {model.positions} tokens a sentence, one has {longest}"
            )
        reference = _style(model, str(request.voice.reference_audio))
        seed_torch(request.seed)
        waves, style = [], None
        with torch.no_grad():
            for tokens in sentences:
                wave, style = _synthesize(model, tokens, reference, style, **settings)
                waves.append(wave)
        # A duration predictor sets the length: there is no generation cap to reach.
        return take("StyleTTS 2 Polish", np.concatenate(waves or [[]]), model.sample_rate)

    return each(requests, generate)


def _style(model, path):
    """The acoustic and prosodic style of a reference recording, encoded once
    (`compute_style` of the repository)."""
    import librosa
    import torch

    if path not in model.styles:
        wave, _ = librosa.load(path, sr=model.sample_rate)
        wave, _ = librosa.effects.trim(wave, top_db=30)
        mel = (torch.log(1e-5 + model.to_mel(torch.from_numpy(wave).float())[None]) - MEL_MEAN) / MEL_STD
        mel = mel.to(model.device)[:, None]
        with torch.no_grad():
            model.styles[path] = torch.cat(
                [model.parts.style_encoder(mel), model.parts.predictor_encoder(mel)], dim=1
            )
    return model.styles[path]


def _synthesize(model, tokens, reference, previous, alpha, beta, diffusion_steps, embedding_scale):
    """`LFinference` of the repository's LibriTTS notebook for one text: its audio and the
    style it was spoken in. `previous` is the style of the text before it, if any."""
    import torch

    parts, device, dim = model.parts, model.device, model.style_dim
    tokens = torch.LongTensor(tokens).to(device)[None]
    lengths = torch.LongTensor([tokens.shape[-1]]).to(device)
    mask = torch.zeros_like(tokens, dtype=torch.bool)
    encoded = parts.text_encoder(tokens, lengths, mask)
    bert = parts.bert(tokens, attention_mask=(~mask).int())
    style = model.sampler(
        noise=torch.randn((1, 2 * dim))[:, None].to(device),
        embedding=bert,
        embedding_scale=embedding_scale,
        features=reference,
        num_steps=diffusion_steps,
    ).squeeze(1)
    if previous is not None:
        style = BLEND * previous + (1 - BLEND) * style
    acoustic = alpha * style[:, :dim] + (1 - alpha) * reference[:, :dim]
    prosodic = beta * style[:, dim:] + (1 - beta) * reference[:, dim:]
    prosody = parts.predictor.text_encoder(
        parts.bert_encoder(bert).transpose(-1, -2), prosodic, lengths, mask
    )
    hidden, _ = parts.predictor.lstm(prosody)
    durations = torch.sigmoid(parts.predictor.duration_proj(hidden)).sum(-1).round().clamp(min=1).long()[0]
    # Token i fills its predicted number of frames.
    frames = torch.repeat_interleave(torch.arange(len(durations), device=device), durations)
    alignment = (frames[None] == torch.arange(len(durations), device=device)[:, None]).float()[None]
    pitch, energy = parts.predictor.F0Ntrain(prosody.transpose(-1, -2) @ alignment, prosodic)
    audio = parts.decoder(encoded @ alignment, pitch, energy, acoustic)
    return audio.squeeze().cpu().numpy()[..., :-TAIL], torch.cat([acoustic, prosodic], dim=-1)


def synthesize_styletts2_pl(spec, request):
    (audio,) = batch_styletts2_pl(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_styletts2_pl.batch = batch_styletts2_pl
