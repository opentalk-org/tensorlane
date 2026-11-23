"""Pocket: a training-format flow language model over Mimi latents, Polish and English.
It clones the voice of a reference recording. The training repository holds its code;
`spec["source"]` is that checkout."""

import json
from functools import cache

LOADED = (
    "source",
    "training_config",
    "vocabulary",
    "checkpoint",
    "mimi",
    "espeak_library",
    "device",
    "threads",
)


def load_weights(path, module, architecture, name):
    """Loads a training-format weights file whose architecture, keys, shapes and dtypes all match."""
    import torch

    saved = torch.load(path, map_location="cpu", weights_only=True, mmap=True)
    if set(saved) != {"format", "architecture", "name", "state"}:
        raise ValueError("Not a training-format weights asset")
    if saved["format"] != 1 or saved["architecture"] != architecture or saved["name"] != name:
        raise ValueError("Checkpoint architecture or format differs")
    expected, state = module.state_dict(), saved["state"]
    if set(expected) != set(state):
        raise ValueError("Checkpoint parameter keys differ")
    for key, value in expected.items():
        if value.shape != state[key].shape or value.dtype != state[key].dtype:
            raise ValueError(f"Checkpoint tensor shape or dtype differs: {key}")
    module.load_state_dict(state, strict=True, assign=True)


def checkout(source):
    """Puts a training checkout first on the path. Pocket and Ming come from checkouts of
    one package at different commits, so the modules of the other leave `sys.modules`; a
    loaded model keeps the functions it calls."""
    import sys

    for name in [name for name in sys.modules if name.split(".")[0] == "traintts"]:
        del sys.modules[name]
    sys.path.insert(0, source)


def loaded(spec):
    """The cache key of a loaded model: the spec without its inference settings."""
    return json.dumps({key: spec[key] for key in LOADED if key in spec}, sort_keys=True)


@cache
def load_pocket(serialized):
    import hashlib
    import importlib.util
    from pathlib import Path
    from types import SimpleNamespace

    import torch

    spec = json.loads(serialized)
    checkout(spec["source"])
    from phonemizer.backend import EspeakBackend
    from phonemizer.backend.espeak.wrapper import EspeakWrapper
    from traintts.data import decode_wav, make_pocket_batch
    from traintts.modules.flow_lm import build_flow_lm, init_states
    from traintts.modules.mimi import build_mimi
    from traintts.train_pocket import encode_batch, generate, prompt_styles

    torch.set_num_threads(spec["threads"])
    config = json.loads(Path(spec["training_config"]).read_text())["app"]
    vocabulary = Path(spec["vocabulary"])
    architecture = dict(
        model=config["model"], vocabulary_sha256=hashlib.sha256(vocabulary.read_bytes()).hexdigest()
    )
    device = torch.device(spec.get("device", "cpu"))
    model = build_flow_lm(config["model"])
    load_weights(spec["checkpoint"], model, architecture, "pocket")
    mimi = build_mimi(config["mimi"])
    load_weights(spec["mimi"], mimi, config["mimi"], "mimi")
    EspeakWrapper.set_library(spec["espeak_library"])
    module_spec = importlib.util.spec_from_file_location(
        "checkpoint_phonemizer", Path(spec["source"]) / "scripts/build_pocket_ft.py"
    )
    helpers = importlib.util.module_from_spec(module_spec)
    module_spec.loader.exec_module(helpers)
    return SimpleNamespace(
        config=config,
        vocabulary=json.loads(vocabulary.read_text()),
        device=device,
        model=model.to(device).eval().requires_grad_(False),
        mimi=mimi.to(device).eval().requires_grad_(False),
        phonemizers={
            language: EspeakBackend(
                code, preserve_punctuation=True, with_stress=True, tie=True, language_switch="remove-flags"
            )
            for language, code in (("pl", "pl"), ("en", "en-us"))
        },
        phonemize=helpers.phonemize,
        voices={},
        prompts={},
        ratio=round(mimi.encoder_frame_rate / mimi.frame_rate),
        generate=generate,
        init_states=init_states,
        decode_wav=decode_wav,
        make_batch=make_pocket_batch,
        encode_batch=encode_batch,
        prompt_styles=prompt_styles,
    )


def batch_pocket(spec, requests):
    """One audio per request, or the exception that take failed with. Each take samples
    from its own seed's generator."""
    import torch

    from examples.speech.benchmark.types import Audio, GenerationLimitError

    pocket = load_pocket(loaded(spec))
    overrides = spec.get("inference", {})
    if set(overrides) - set(pocket.config["inference"]):
        raise ValueError("Unknown Pocket inference settings")
    settings = {**pocket.config["inference"], **overrides}
    outputs, prepared, indices = [None] * len(requests), [], []
    with torch.no_grad():
        for i, request in enumerate(requests):
            try:
                prepared.append(_prepare(pocket, request))
                indices.append(i)
            except Exception as error:
                if "out of memory" in str(error).lower():
                    raise
                outputs[i] = error
        if not indices:
            return outputs
        latents = pocket.generate(
            pocket.model,
            [batch["text_tokens"][0] for batch, _, _ in prepared],
            torch.cat([batch["language"] for batch, _, _ in prepared]),
            torch.cat([batch["modality"] for batch, _, _ in prepared]),
            [voice for _, voice, _ in prepared],
            torch.cat([styles for _, _, styles in prepared]),
            settings["max_frames"],
            settings["temperature"],
            settings["n_steps"],
            settings["cfg_coef"],
            settings["voice_cfg_coef"],
            settings["eos_threshold"],
            settings["eos_countdown"],
            generators=[torch.Generator(device=pocket.device).manual_seed(requests[i].seed) for i in indices],
        )
        for i, latent in zip(indices, latents, strict=True):
            if len(latent) >= settings["max_frames"]:
                outputs[i] = GenerationLimitError(
                    f"Pocket reached its generation limit of {settings['max_frames']} frames"
                )
            elif len(latent) < 8:
                outputs[i] = ValueError(
                    f"Generation ended at {len(latent)} frames; valid range is 8..{settings['max_frames'] - 1}"
                )
            else:
                state = pocket.init_states(pocket.mimi, 1, (len(latent) + 8) * pocket.ratio)
                audio = pocket.mimi.decode_from_latent(latent[None], state)[0, 0].float().cpu().numpy()
                outputs[i] = Audio(audio, pocket.mimi.sample_rate)
    return outputs


def _prepare(pocket, request):
    """The model inputs of one take: its token batch, the reference's latents and styles."""
    from pathlib import Path

    import torch

    phonemes = pocket.phonemize(pocket.phonemizers[request.language], request.text)
    unknown = set(phonemes) - set(pocket.vocabulary["symbols"])
    if unknown:
        raise ValueError(f"Phonemes outside checkpoint vocabulary: {sorted(unknown)}")
    if request.voice.reference_audio is None:
        raise ValueError("Pocket needs a reference recording")
    reference = str(request.voice.reference_audio)
    if reference not in pocket.voices:
        pocket.voices[reference] = pocket.decode_wav(Path(reference).read_bytes())
    row = dict(
        id=request.case_id,
        text=request.text,
        phon=phonemes,
        language=request.language,
        audio=torch.zeros(1920),
        voice=pocket.voices[reference],
    )
    batch = pocket.make_batch(
        [row],
        pocket.vocabulary,
        pocket.config["data"] | {"max_voice_prompt_sec": 10.0},
        torch.zeros(1),
        torch.zeros(1, dtype=torch.bool),
        torch.ones(1, dtype=torch.bool),
    )
    if reference not in pocket.prompts:
        _, _, latents, lengths = pocket.encode_batch(pocket.mimi, batch, pocket.device)
        voices = [latents[b, : int(n)] for b, n in enumerate(lengths)]
        pocket.prompts[reference] = (voices, pocket.prompt_styles(pocket.model, voices))
    voices, styles = pocket.prompts[reference]
    return batch, voices[0], styles


def synthesize_pocket(spec, request):
    (audio,) = batch_pocket(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_pocket.batch = batch_pocket
