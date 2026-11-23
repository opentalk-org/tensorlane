"""Ming: a training-format flow language model over VAE latents, Polish and English. It
clones the voice of a reference recording, which needs its transcript, or speaks in a
voice described by `voice.parameters["ming"]`. The training repository holds its code;
`spec["source"]` is that checkout."""

from functools import cache

from examples.speech.models.pocket import checkout, load_weights

LOADED = ("source", "training_config", "tokenizer", "checkpoint", "vae", "campplus", "device", "threads")


def loaded(spec):
    """The cache key of a loaded model: the spec without its inference settings."""
    import json

    return json.dumps({key: spec[key] for key in LOADED if key in spec}, sort_keys=True)


@cache
def load_ming(serialized):
    import hashlib
    import json
    from pathlib import Path
    from types import SimpleNamespace

    import torch

    spec = json.loads(serialized)
    checkout(spec["source"])
    from tokenizers import Tokenizer
    from traintts.data import decode_wav
    from traintts.modules.campplus import CAMPPlus
    from traintts.modules.ming import VAE, MingTTS
    from traintts.train_ming import encode, generate, make_ming_batch, prefixes_of

    torch.set_num_threads(spec["threads"])
    device = torch.device(spec.get("device", "cpu"))
    config = spec["training_config"]
    tokenizer = Path(spec["tokenizer"])
    architecture = dict(
        model=config["model"], tokenizer_sha256=hashlib.sha256(tokenizer.read_bytes()).hexdigest()
    )
    with torch.device("meta"):
        model = MingTTS(config["model"])
        vae = VAE(config["vae"]).bfloat16()
    load_weights(spec["checkpoint"], model, architecture, "ming")
    load_weights(spec["vae"], vae, config["vae"], "ming_vae")
    model = model.to(device).eval().requires_grad_(False)
    vae.decoder.head.window = torch.hann_window(vae.decoder.head.n_fft)
    vae = vae.to(device, torch.bfloat16 if device.type == "cuda" else torch.float32)
    vae = vae.eval().requires_grad_(False)
    vae.decoder.head.window = torch.hann_window(vae.decoder.head.n_fft, device=device)
    if any(tensor.is_meta for tensor in [*model.parameters(), *vae.parameters()]):
        raise ValueError("Ming checkpoint left unmaterialized parameters")
    if device.type == "cuda":
        model.flow = _cuda_graphs(model.flow)
    return SimpleNamespace(
        config=config,
        device=device,
        model=model,
        vae=vae,
        tokenizer=Tokenizer.from_file(str(tokenizer)),
        tokenizer_path=str(tokenizer),
        control_tokenizer=None,
        campplus=CAMPPlus(spec["campplus"], spec["threads"]),
        prompts={},
        generate=generate,
        decode_wav=decode_wav,
        encode=encode,
        make_batch=make_ming_batch,
        prefixes_of=prefixes_of,
    )


def _cuda_graphs(module):
    """The module replayed from one CUDA graph per input shape."""
    import torch

    class Graphs(torch.nn.Module):
        def __init__(self):
            super().__init__()
            self.module = module
            self.graphs = {}

        def forward(self, *args):
            key = tuple((tuple(value.shape), value.dtype, value.device) for value in args)
            if key not in self.graphs:
                inputs = [value.clone() for value in args]
                stream = torch.cuda.Stream()
                stream.wait_stream(torch.cuda.current_stream())
                with torch.cuda.stream(stream):
                    for _ in range(3):
                        self.module(*inputs)
                torch.cuda.current_stream().wait_stream(stream)
                graph = torch.cuda.CUDAGraph()
                with torch.cuda.graph(graph):
                    output = self.module(*inputs)
                self.graphs[key] = inputs, graph, output
            inputs, graph, output = self.graphs[key]
            for target, source in zip(inputs, args, strict=True):
                target.copy_(source)
            graph.replay()
            return output

    return Graphs()


def batch_ming(spec, requests):
    """One audio per request, or the exception that take failed with. Each take samples
    from its own seed's generator."""
    import torch

    from examples.speech.benchmark.types import Audio, GenerationLimitError

    ming = load_ming(loaded(spec))
    overrides = spec.get("inference", {})
    if set(overrides) - set(ming.config["inference"]):
        raise ValueError("Unknown Ming inference settings")
    settings = {**ming.config["inference"], **overrides}
    outputs, prefixes, histories, indices = [None] * len(requests), [], [], []
    with torch.inference_mode():
        for i, request in enumerate(requests):
            try:
                prefix, history = (
                    _native_prefix(ming, request)
                    if request.voice.reference_audio is None
                    else _clone_prefix(ming, request)
                )
                prefixes.extend(prefix)
                histories.append(history)
                indices.append(i)
            except Exception as error:
                if "out of memory" in str(error).lower():
                    raise
                outputs[i] = error
        if not indices:
            return outputs
        generators = [torch.Generator(device=ming.device).manual_seed(requests[i].seed) for i in indices]
        with _autocast(ming):
            latents = ming.generate(
                ming.model, prefixes, torch.cat(histories), dict(settings, generators=generators)
            )
            for i, latent in zip(indices, latents, strict=True):
                if len(latent) >= settings["max_frames"]:
                    outputs[i] = GenerationLimitError(
                        f"Ming reached its generation limit of {settings['max_frames']} frames"
                    )
                elif len(latent) < 5:
                    outputs[i] = ValueError(f"Ming generation ended at {len(latent)} frames")
                else:
                    audio = ming.vae.decoder(latent[None]).float()[0]
                    samples = len(latent) * 4 * ming.config["vae"]["hop"]
                    outputs[i] = Audio(audio[:samples].cpu().numpy(), ming.config["vae"]["sample_rate"])
    return outputs


def _autocast(ming):
    import torch

    return torch.autocast(
        device_type=ming.device.type, dtype=torch.bfloat16, enabled=ming.device.type == "cuda"
    )


def _clone_prefix(ming, request):
    """The prompt of a take that clones its reference recording."""
    from pathlib import Path

    import torch

    voice = request.voice
    if not voice.reference_text:
        raise ValueError("Ming reference conditioning needs the active recording transcript")
    reference = str(voice.reference_audio)
    if reference not in ming.prompts:
        ming.prompts[reference] = dict(waveform=ming.decode_wav(Path(reference).read_bytes()))
    prompt = ming.prompts[reference]
    row = dict(
        id=request.case_id,
        text=request.text,
        language=request.language,
        audio=torch.zeros(1920),
        voice=prompt["waveform"],
        voice_text=voice.reference_text,
    )
    data = {
        **ming.config["data"],
        "max_voice_prompt_sec": max(
            ming.config["data"].get("max_voice_prompt_sec", 0), len(prompt["waveform"]) / 24000
        ),
    }
    batch = ming.make_batch([row], ming.tokenizer, data, torch.zeros(1, dtype=torch.bool))
    if "latents" not in prompt:
        with torch.random.fork_rng(devices=[ming.device.index or 0] if ming.device.type == "cuda" else []):
            torch.manual_seed(ming.config["inference"]["seed"])
            latents, mask = ming.encode(
                ming.vae, batch["voice_audio"], batch["num_voice_prompt_frames"], ming.device
            )
        prompt["latents"] = latents[0][mask[0]]
        prompt["speaker"] = ming.campplus(prompt["waveform"], 24000)[None]
    controls = voice.parameters.get("ming")
    if controls:
        if controls.get("task") != "FREEFORM":
            raise ValueError("Reference voices accept FREEFORM style instructions")
        ids, positions, latent = _controlled_ids(
            ming, request, prompt_text=voice.reference_text, prompt_latent_steps=len(prompt["latents"])
        )
        if len(positions) != 1 or latent < 0:
            raise ValueError("Styled reference prompt has invalid conditioning slots")
        batch["prompt_ids"] = [torch.tensor(ids[:latent], dtype=torch.long)]
        batch["slots"] = positions
    with _autocast(ming):
        return ming.prefixes_of(ming.model, batch, [prompt["latents"]], prompt["speaker"], range(1))


def _native_prefix(ming, request):
    """The prompt of a take in a voice described by its controls, with no recording."""
    import torch

    ids, positions, latent = _controlled_ids(ming, request)
    if len(positions) != 1 or latent != -1:
        raise ValueError("Native Ming prompt unexpectedly contains acoustic conditioning")
    prefix = ming.model.embed(torch.tensor(ids, device=ming.device))
    prefix[positions[0]] = 0
    return [prefix.float()], torch.zeros(1, ming.model.ldim, device=ming.device)


def _controlled_ids(ming, request, *, prompt_text=None, prompt_latent_steps=0):
    from prompt_contract import build_input_ids, validate_tokenizer
    from transformers import PreTrainedTokenizerFast
    from tts_tasks import build_task_generation_kwargs

    controls = request.voice.parameters.get("ming") or {}
    if controls.get("task") not in ("IP", "VOICE_DESIGN", "FREEFORM"):
        raise ValueError("Unsupported native Ming voice task")
    extra = set(controls) - {"task", "controls", "instruction", "instruction_schema"}
    if extra:
        raise ValueError(f"Unknown Ming voice fields: {sorted(extra)}")
    reference = request.voice.reference_audio
    generated = build_task_generation_kwargs(
        **controls,
        text=request.text,
        language_id=request.language,
        use_zero_spk_emb=reference is None,
        use_spk_emb=reference is not None,
        prompt_wav_path=None if reference is None else str(reference),
        prompt_text=prompt_text,
    )
    if ming.control_tokenizer is None:
        ming.control_tokenizer = PreTrainedTokenizerFast(tokenizer_file=ming.tokenizer_path)
        validate_tokenizer(ming.control_tokenizer, "dense")
    return build_input_ids(
        ming.control_tokenizer,
        "dense",
        generated["prompt"],
        generated["text"],
        num_speakers=1,
        instruction=generated["instruction"],
        prompt_text=prompt_text,
        prompt_latent_steps=prompt_latent_steps,
    )


def synthesize_ming(spec, request):
    (audio,) = batch_ming(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_ming.batch = batch_ming
