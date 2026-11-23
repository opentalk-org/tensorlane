"""Beetle: the flow-tts-beetle joint model, Polish and English. An AR model over text units
writes frame codes, a NAR flow renders them to Ming VAE latents. It clones the voice of a
reference recording, without its transcript: the prompt has one voice entry
`{1} voice: [EMB] [AUDIO]`, as in training. The training repository holds its code;
`spec["source"]` is that checkout."""

from functools import cache

from examples.speech.models.pocket import checkout

LOADED = ("source", "training_config", "checkpoint", "vae", "jdc", "campplus", "tokenizer", "vocabulary", "device", "threads")


def loaded(spec):
    """The cache key of a loaded model: the spec without its inference settings."""
    import json

    return json.dumps({key: spec[key] for key in LOADED if key in spec}, sort_keys=True)


@cache
def load_beetle(serialized):
    import json
    from types import SimpleNamespace

    import torch

    spec = json.loads(serialized)
    checkout(spec["source"])
    from traintts.checkpoints import load_weights
    from traintts.data import decode_audio
    from traintts.modules.alignment import LogMel
    from traintts.modules.campplus import CAMPPlus
    from traintts.modules.ming_vae import VAE
    from traintts.modules.pitch import JDCNet
    from traintts.modules.tts import TTS
    from traintts.prompt import load_tokenizer, render_prompt, training_body
    from traintts.synthesize import synthesize, voice_register

    torch.set_num_threads(spec["threads"])
    device = torch.device(spec.get("device", "cpu"))
    config = spec["training_config"]
    model_config = config["model"]
    jdc = JDCNet(model_config["pitch"])
    load_weights(spec["jdc"], jdc, model_config["jdc"], "jdc")
    vae = VAE(model_config["vae"]).bfloat16()
    load_weights(spec["vae"], vae, model_config["vae"], "ming_vae")
    frozen = dict(jdc=jdc, vae=vae, logmel=LogMel(model_config["tts"]["alignment"]["mel"]))
    frozen = {name: module.to(device).eval().requires_grad_(False) for name, module in frozen.items()}
    model = TTS({name: model_config[name] for name in ("mmbert", "speller", "smollm2", "tts")})
    load_weights(spec["checkpoint"], model, model_config, "tts")
    model = model.to(device).eval().requires_grad_(False)
    with open(spec["vocabulary"]) as file:
        vocabulary = json.load(file)
    return SimpleNamespace(
        config=config,
        device=device,
        model=model,
        frozen=frozen,
        tokenizer=load_tokenizer(spec["tokenizer"]),
        vocabulary=vocabulary,
        campplus=CAMPPlus(spec["campplus"], spec["threads"]),
        references={},
        decode_audio=decode_audio,
        render_prompt=render_prompt,
        training_body=training_body,
        synthesize=synthesize,
        voice_register=voice_register,
    )


def _reference(beetle, path, seconds):
    """A reference recording's [AUDIO] clip, speaker vector and register, from its first
    `seconds` (training voice clips are 3-15 s)."""
    import soundfile as sf
    import torch

    key = (str(path), seconds)
    if key not in beetle.references:
        samples, rate = sf.read(str(path), dtype="float32", always_2d=True)
        waveform = torch.from_numpy(samples.mean(axis=1))[: round(seconds * rate)]
        config = beetle.config
        rates = [config["vae_rate"], config["sample_rate"]]
        copies = beetle.decode_audio(waveform, rate, rates, config["frame_seconds"])
        beetle.references[key] = dict(
            clip=(copies[config["vae_rate"]], config["vae_rate"]),
            speaker=beetle.campplus(waveform, rate),
            register=beetle.voice_register([copies[config["sample_rate"]]], beetle.frozen["jdc"], config, beetle.device),
        )
    return beetle.references[key]


def batch_beetle(spec, requests):
    """One audio per request, or the exception that take failed with. Each take samples
    from its own seed's generator."""
    import torch

    from examples.speech.benchmark.types import Audio, GenerationLimitError

    beetle = load_beetle(loaded(spec))
    overrides = spec.get("inference", {})
    if set(overrides) - set(beetle.config["synthesis"]):
        raise ValueError("Unknown Beetle synthesis settings")
    settings = {**beetle.config["synthesis"], **overrides}
    outputs = []
    for request in requests:
        try:
            if request.voice.reference_audio is None:
                raise ValueError("Beetle clones a reference recording")
            reference = _reference(beetle, request.voice.reference_audio, spec.get("reference_seconds", 15.0))
            body, _ = beetle.training_body(request.text, [])
            prompt = beetle.render_prompt(None, None, [dict(emb=True, audio=True)], body)
            result = beetle.synthesize(
                beetle.model,
                beetle.frozen,
                beetle.tokenizer,
                beetle.vocabulary,
                prompt,
                request.language,
                [reference["clip"]],
                {1: reference["speaker"]},
                {1: reference["register"]},
                settings,
                beetle.config,
                torch.Generator().manual_seed(request.seed),
            )
            if not result["ended"]:
                outputs.append(
                    GenerationLimitError(f"Beetle reached its generation limit of {settings['max_frames']} frames")
                )
            else:
                outputs.append(Audio(result["audio"].float().numpy(), beetle.config["vae_rate"]))
        except Exception as error:
            if "out of memory" in str(error).lower():
                raise
            outputs.append(error)
    return outputs


def synthesize_beetle(spec, request):
    (audio,) = batch_beetle(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_beetle.batch = batch_beetle
