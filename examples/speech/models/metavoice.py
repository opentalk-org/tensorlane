"""MetaVoice-1B: MetaVoice's 1.2B English model (two GPT stages over Encodec tokens, then
multi-band diffusion and DeepFilterNet), no Polish, Apache 2.0. It clones the voice of a
reference recording of at least 30 s (no transcript used) and needs a GPU.

Status: run against the weights on CUDA, English, with MetaVoice's clips Bria, Alex and
Jacob. MetaVoice's `TTS.synthesise` generates one utterance per call: 102 takes in 665 s, 60 s
of it the load and torch.compile, 6 s a take after it. The adapter runs the first stage of
8 takes together with its step as a CUDA graph (7.7 ms a step for 8 takes, where `synthesise`
writes 330 tokens a second for one) and the other steps as `synthesise` does, the enhancer
beside them: 16 takes in 40 s, and 16 takes with four at the limit in 72 s with the load,
about 5 minutes projected for 102 takes; 9.8 GB of GPU memory with takes of up to 1240
tokens, more with takes at the limit (not measured). Word error rate 6% on 89 takes,
the misses on texts of one to three words. The first stage's context of 2048 tokens holds
about 13 s of audio: the texts of 250 and 500 characters reach it and fail, where
`synthesise` returns their audio cut off; a take under 0.4 s fails in MetaVoice's decoder.
MetaVoice pins Python 3.10, torch 2.2 and NumPy 1; the environment here is Python 3.12 with
torch 2.8 and NumPy 2, where two of its libraries do not run as it calls them:
DeepFilterNet's Python package has no build (the adapter runs DeepFilterNet's own
executable, the same DeepFilterNet3 model), and audiocraft writes audio through an `ffmpeg`
executable (the adapter writes the same samples with soundfile).
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import seed_torch, take

MODEL_ID = "metavoiceio/metavoice-1B-v0.1"
MODEL_REVISION = "d7237c5cb970da187623738f2957b338f3b0889a"
WEIGHTS = "first_stage.pt"
ENHANCER = (
    "https://github.com/Rikorose/DeepFilterNet/releases/download/v0.5.6/"
    "deep-filter-0.5.6-x86_64-unknown-linux-musl"
)
ENHANCER_SHA256 = "70775e251eee44c0f2451a1e833326cf8bcbbe304d3e7cd12851e6fce72ef7da"
# DeepFilterNet3's sample rate, at which MetaVoice saves its audio.
ENHANCED_RATE = 48000
# Takes whose first stage runs together: each holds 0.8 GB of attention cache at full length.
ROWS = 8
# Positions by which the attention cache grows.
WINDOW = 256
# Steps between two looks at which takes have ended.
CHECK = 16
# The first stage writes the codes of two codebooks, 1024 each, then this token.
END_OF_AUDIO = 2048
# Enhancer processes at once: each is one thread of a CPU.
ENHANCERS = 8


@cache
def load_metavoice(model_id, revision, checkpoint):
    import os
    import sys
    import tempfile
    from pathlib import Path
    from types import ModuleType, SimpleNamespace

    import torch
    from huggingface_hub import snapshot_download

    # MetaVoice's and audiocraft's checkpoints hold their configurations as objects.
    os.environ["TORCH_FORCE_NO_WEIGHTS_ONLY_LOAD"] = "1"
    # `fam` imports DeepFilterNet's Python package for the enhancer that `_enhance` replaces.
    stand_in = ModuleType("df.enhance")
    stand_in.enhance = stand_in.init_df = stand_in.load_audio = stand_in.save_audio = None
    sys.modules.update({"df": ModuleType("df"), "df.enhance": stand_in})
    from fam.llm import decoders
    from fam.llm.adapters import FlattenedInterleavedEncodec2Codebook, TiltedEncodec
    from fam.llm.fast_inference_utils import _load_model
    from fam.llm.inference import EncodecDecoder, InferenceConfig, Model
    from fam.llm.utils import get_default_dtype, normalize_text
    from fam.quantiser.text.tokenise import TrainedBPETokeniser

    decoders.audio_write = _write
    path = snapshot_download(model_id, revision=revision)
    dtype = get_default_dtype()
    first, tokenizer, speakers = _load_model(
        Path(checkpoint or f"{path}/{WEIGHTS}"),
        Path(f"{path}/speaker_encoder.pt"),
        "cuda",
        getattr(torch, dtype),
    )
    # The second stage and its decoder, as `fast_inference.TTS` builds them.
    second = Model(
        InferenceConfig(
            ckpt_path=f"{path}/second_stage.pt",
            num_samples=1,
            seed=1337,
            device="cuda",
            dtype=dtype,
            compile=False,
            init_from="resume",
            output_dir=tempfile.mkdtemp(),
        ),
        TrainedBPETokeniser,
        EncodecDecoder,
        data_adapter_fn=TiltedEncodec(end_of_audio_token=1024).decode,
    )
    _keep_failure(second.decoder)
    return SimpleNamespace(
        first=first,
        tokenizer=tokenizer,
        speakers=speakers,
        second=second,
        normalize_text=normalize_text,
        codebooks=FlattenedInterleavedEncodec2Codebook(end_of_audio_token=1024).decode,
        enhancer=_enhancer(),
    )


def _keep_failure(decoder):
    """Keeps as `decoder.failure` the exception of `decoder.decode`, which the second stage
    prints and replaces by None."""
    decode = decoder.decode

    def keeping(**arguments):
        try:
            return decode(**arguments)
        except Exception as error:
            decoder.failure = error
            raise

    decoder.decode = keeping


@cache
def _speaker(model_id, revision, checkpoint, reference):
    """The speaker embedding of a reference recording, [1, 256], which `synthesise` reads
    from the file for every take."""
    import librosa

    if librosa.get_duration(path=reference) < 30:
        raise ValueError("MetaVoice needs a reference recording of at least 30 seconds")
    model = load_metavoice(model_id, revision, checkpoint)
    return model.speakers.embed_utterance_from_file(reference, numpy=False).unsqueeze(0)


def batch_metavoice(spec, requests):
    """One audio per request, or the exception that take failed with. The first stage runs
    for up to `ROWS` takes together, each sampling from its own seed; the second stage and
    the diffusion decoder run one take at a time, seeded by the take, and the enhancer
    beside them."""
    from concurrent.futures import ThreadPoolExecutor

    import torch

    key = spec["model_id"], spec["revision"], checkpoint_file(spec)
    model = load_metavoice(*key)
    settings = dict(top_p=0.95, guidance_scale=3.0, temperature=1.0)
    settings.update(spec.get("inference", {}))
    requests = list(requests)
    outputs = [None] * len(requests)
    device, dtype = model.first.output.weight.device, model.first.output.weight.dtype
    # Per take: its request's place, the text, its tokens and the speaker.
    takes = []
    for at, request in enumerate(requests):
        try:
            text = model.normalize_text(request.text)
            prompt = torch.tensor(model.tokenizer.encode(text), dtype=torch.int, device=device)
            speaker = _speaker(*key, str(request.voice.reference_audio)).to(device=device, dtype=dtype)
            takes.append((at, text, prompt, speaker))
        except Exception as error:
            outputs[at] = _failure(error)
    # Takes of similar length run together: a group runs until its longest take ends.
    takes.sort(key=lambda entry: len(entry[2]))
    enhanced = {}
    with ThreadPoolExecutor(ENHANCERS) as enhancers:
        for group in (takes[at : at + ROWS] for at in range(0, len(takes), ROWS)):
            try:
                made = _first_stage(
                    model.first,
                    [prompt for _, _, prompt, _ in group],
                    [speaker for _, _, _, speaker in group],
                    [requests[at].seed for at, _, _, _ in group],
                    **settings,
                )
            except Exception as error:
                for at, _, _, _ in group:
                    outputs[at] = _failure(error)
                continue
            for (at, text, prompt, speaker), codes in zip(group, made, strict=True):
                if codes is None:
                    outputs[at] = take("MetaVoice", (), ENHANCED_RATE, capped=True)
                    continue
                try:
                    wave = _decode(model, text, prompt.tolist() + codes, speaker, requests[at].seed)
                    enhanced[at] = enhancers.submit(_enhance, model.enhancer, wave, f"{wave}.enhanced")
                except Exception as error:
                    outputs[at] = _failure(error)
    for at, pending in enhanced.items():
        try:
            outputs[at] = _take(pending.result())
        except Exception as error:
            outputs[at] = error
    return outputs


def _failure(error):
    """The failure of one take. A failure of the device is raised: every later call in this
    process fails too."""
    if "cuda" in str(error).lower():
        raise error
    return error


def _take(path):
    """The audio of an enhanced file, which is removed with the file it was made from."""
    import os

    import soundfile

    samples, sample_rate = soundfile.read(path, dtype="float32")
    os.remove(path)
    os.remove(path.removesuffix(".enhanced"))
    return take("MetaVoice", samples, sample_rate)


def _decode(model, text, tokens, speaker, seed):
    """The wav file of one take's first-stage tokens, as `synthesise` makes it: the second
    stage writes the other six codebooks, the diffusion decoder turns the eight into audio."""
    import torch

    _, codes = model.codebooks([tokens])
    seed_torch(seed)
    (stem,) = model.second(
        texts=[text],
        encodec_tokens=[torch.tensor(codes, dtype=torch.int32, device=speaker.device).unsqueeze(0)],
        speaker_embs=speaker.unsqueeze(0),
        batch_size=1,
        guidance_scale=None,
        top_p=None,
        top_k=200,
        temperature=1.0,
        max_new_tokens=None,
    )
    if stem is None:
        raise model.second.decoder.failure
    return f"{stem}.wav"


def _first_stage(model, prompts, speakers, seeds, top_p, guidance_scale, temperature):
    """`fast_inference_utils.generate` for several takes: per take the tokens the first
    stage writes after its prompt, without the token that ends them, or None when the take
    filled the model's context, where `generate` returns the tokens it has. `generate` takes
    one take at 330 tokens a second on an RTX 5090. Here every take has two rows, with and
    without its speaker, as `generate` guides it; the prompts end at the same position of the
    attention cache, so the steps share theirs, and a row counts its positions from its own
    start. Each take draws from the generator of its seed as `generate` samples: the guided
    logits, the temperature, the `top_p` mass."""
    import torch

    device, dtype = prompts[0].device, model.output.weight.dtype
    limit = model.config.block_size
    sizes = [len(prompt) for prompt in prompts]
    longest = max(sizes)
    top_p, guidance_scale, temperature = (
        torch.tensor(value, device=device, dtype=dtype) for value in (top_p, guidance_scale, temperature)
    )
    generators = [torch.Generator(device).manual_seed(seed) for seed in seeds]
    # Tokens each take may write before its positions end.
    budget = torch.tensor([limit - size for size in sizes], device=device)
    made = torch.zeros(len(prompts), limit, dtype=torch.int, device=device)
    # Per take 0 while it runs, the number of its tokens once it ended, -1 at the context's end.
    lengths = torch.zeros(len(prompts), dtype=torch.long, device=device)
    # The takes in the batch: a finished one stays until the batch is halved.
    rows = torch.arange(len(prompts), device=device)
    with torch.inference_mode():
        voice = model.speaker_cond_pos(torch.cat(speakers))[:, None]
        steps = _Steps(
            model,
            torch.tensor([longest - size for size in sizes] * 2, device=device),
            torch.cat([voice, torch.zeros_like(voice)]),
        )
        padded = [torch.nn.functional.pad(prompt, (longest - len(prompt), 0)) for prompt in prompts]
        logits = steps.prefill(torch.stack(padded).repeat(2, 1))
        for step in range(limit - min(sizes)):
            conditioned, unconditioned = logits.chunk(2)
            logits = guidance_scale * conditioned + (1 - guidance_scale) * unconditioned
            logits = logits / torch.max(temperature, 1e-5 * torch.ones_like(temperature))
            ordered, order = torch.sort(logits, descending=False)
            unlikely = ordered.softmax(dim=-1).cumsum(dim=-1) <= (1 - top_p)
            unlikely[:, -1] = False
            likely = logits.masked_fill(unlikely.scatter(1, order, unlikely), -torch.inf).softmax(dim=-1)
            noise = torch.stack(
                [
                    torch.empty(likely.shape[1], device=device).exponential_(generator=generator)
                    for generator in generators
                ]
            )
            token = torch.argmax(likely.float() / noise, dim=-1)
            made[rows, step] = token.int()
            ended = torch.where(token == END_OF_AUDIO, step + 1, -1)
            finished = (token == END_OF_AUDIO) | (step + 1 >= budget[rows])
            lengths[rows] = torch.where(finished & (lengths[rows] == 0), ended, lengths[rows])
            # Reading who has ended waits for the device, so the steps between two readings queue up.
            if (step + 1) % CHECK == 0:
                keep = lengths[rows] == 0
                running = int(keep.sum())
                if not running:
                    break
                if running <= len(rows) // 2:
                    rows, token = rows[keep], token[keep]
                    generators = [
                        generator for generator, kept in zip(generators, keep.tolist(), strict=True) if kept
                    ]
                    steps.keep(keep.repeat(2))
            logits = steps.step(token.repeat(2))
    return [
        row[: length - 1].tolist() if length > 0 else None
        for row, length in zip(made, lengths.tolist(), strict=True)
    ]


class _Steps:
    """The first stage's forward pass for the rows still running. The keys and values grow
    `WINDOW` positions at a time, where MetaVoice's `KVCache` has the context's length and
    is copied at every token; the step for one more token is a CUDA graph, recorded again
    when the width or the rows change. Row `b` starts at position `starts[b]`."""

    def __init__(self, model, starts, voice):
        self.model, self.starts, self.voice = model, starts, voice
        # Per layer, by position: [rows, heads, width, size].
        self.keys, self.values = [None] * len(model.layers), [None] * len(model.layers)
        self.graph = None

    def prefill(self, tokens):
        """The logits after the prompts, [rows, tokens], which end at the same position."""
        import torch

        count = tokens.shape[1]
        self.at, self.width = count, (count // WINDOW + 1) * WINDOW
        # The position of the next token.
        self.position = torch.tensor([count], device=tokens.device)
        positions = torch.arange(count, device=tokens.device)
        places = torch.arange(self.width, device=tokens.device)
        # A position sees its row's earlier positions, and itself: the padding before a prompt sees nothing else.
        seen = (places <= positions[:, None]) & (
            (places >= self.starts[:, None, None]) | (places == positions[:, None])
        )

        def write(memories, at, part):
            # Zeros: a masked position's weight is 0, and 0 times an unwritten NaN is not.
            memories[at] = part.new_zeros(*part.shape[:2], self.width, part.shape[3])
            memories[at][:, :, :count] = part
            return memories[at]

        return self._logits(tokens, (positions - self.starts[:, None]).clamp(min=0), seen[:, None], write)

    def step(self, tokens):
        """The logits after `tokens`, the token each row drew, [rows]."""
        import torch

        if self.at == self.width:
            self._fit(self.width + WINDOW)
        if tokens.device.type != "cuda":
            self.tokens = tokens[:, None]
            logits = self._step()
        else:
            if self.graph is None:
                self.tokens = tokens[:, None].clone()
                # Run once outside the graph: a step only writes its own position.
                self._step()
                self.graph = torch.cuda.CUDAGraph()
                with torch.cuda.graph(self.graph):
                    self.logits = self._step()
            else:
                self.tokens.copy_(tokens[:, None])
            self.graph.replay()
            logits = self.logits
        self.position += 1
        self.at += 1
        return logits

    def keep(self, rows):
        """Drops the rows that `rows` marks False."""
        self.starts, self.voice = self.starts[rows], self.voice[rows]
        self._fit(self.width, rows)

    def _fit(self, width, rows=slice(None)):
        """The keys and values of `rows`, `width` positions wide."""
        for memories in (self.keys, self.values):
            for at, memory in enumerate(memories):
                memory = memory[rows]
                memories[at] = memory.new_zeros(*memory.shape[:2], width, memory.shape[3])
                memories[at][:, :, : memory.shape[2]] = memory
        self.width, self.graph = width, None

    def _step(self):
        import torch

        places = torch.arange(self.width, device=self.position.device)
        seen = (places >= self.starts[:, None]) & (places <= self.position)
        own = (self.position - self.starts).clamp(max=self.model.config.block_size - 1)[:, None]

        def write(memories, at, part):
            return memories[at].index_copy_(2, self.position, part)

        return self._logits(self.tokens, own, seen[:, None, None], write)

    def _logits(self, tokens, own, seen, write):
        """MetaVoice's `Transformer.forward` for `tokens`, [rows, tokens], at the positions
        `own` of their rows: the logits after the last. `write` puts a layer's new keys or
        values in their place and returns all of that layer's."""
        import torch

        model = self.model
        rows, count = tokens.shape
        x = model.tok_embeddings(tokens) + model.pos_embeddings(own) + self.voice
        for at, layer in enumerate(model.layers):
            attention = layer.attention
            shared = attention.n_local_heads * attention.head_dim
            query, key, value = (
                part.view(rows, count, -1, attention.head_dim).transpose(1, 2)
                for part in attention.wqkv(layer.attention_norm(x)).split(
                    [attention.dim, shared, shared], dim=-1
                )
            )
            attended = torch.nn.functional.scaled_dot_product_attention(
                query, write(self.keys, at, key), write(self.values, at, value), attn_mask=seen
            )
            x = x + attention.wo(attended.transpose(1, 2).reshape(rows, count, -1))
            x = x + layer.feed_forward(layer.ffn_norm(x))
        return model.output(model.norm(x[:, -1]))


def _enhancer():
    """DeepFilterNet's `deep-filter` executable, downloaded once and checked by its hash."""
    import hashlib
    import os
    import tempfile
    import urllib.request
    from pathlib import Path

    from huggingface_hub import constants

    target = Path(constants.HF_HOME, "code", ENHANCER.rsplit("/", 1)[1])
    if not target.exists():
        target.parent.mkdir(parents=True, exist_ok=True)
        with urllib.request.urlopen(ENHANCER) as response:
            program = response.read()
        if hashlib.sha256(program).hexdigest() != ENHANCER_SHA256:
            raise ValueError("DeepFilterNet's executable differs from the pinned one")
        with tempfile.NamedTemporaryFile(dir=target.parent, delete=False) as scratch:
            scratch.write(program)
        os.chmod(scratch.name, 0o755)
        os.replace(scratch.name, target)
    return str(target)


def _enhance(program, audio_file, output_file):
    """MetaVoice's `DFEnhancer`: `audio_file` through DeepFilterNet3 at 48 kHz, as 16-bit
    audio of the same length in `output_file`, whose path it returns."""
    import subprocess
    import tempfile
    from pathlib import Path

    import soundfile
    import torch
    import torchaudio

    samples, rate = soundfile.read(audio_file, dtype="float32", always_2d=True)
    # DeepFilterNet's `load_audio` resamples with this filter width.
    wave = torchaudio.functional.resample(
        torch.from_numpy(samples.T), rate, ENHANCED_RATE, lowpass_filter_width=16
    )
    with tempfile.TemporaryDirectory() as scratch:
        noisy = Path(scratch, "noisy.wav")
        # The executable drops its delay (`-D`) and a last partial frame, under 0.05 s together.
        padded = torch.nn.functional.pad(wave, (0, ENHANCED_RATE // 10))
        soundfile.write(noisy, padded.T.numpy(), ENHANCED_RATE, subtype="PCM_16")
        subprocess.run([program, "-D", "-o", f"{scratch}/out", str(noisy)], check=True, capture_output=True)
        enhanced, _ = soundfile.read(f"{scratch}/out/noisy.wav", dtype="int16", always_2d=True)
    soundfile.write(output_file, enhanced[: wave.shape[1]], ENHANCED_RATE, subtype="PCM_16", format="WAV")
    return output_file


def _write(stem_name, wav, sample_rate, **normalization):
    """audiocraft's `audio_write` for a 16-bit wav, which it pipes to an `ffmpeg` executable."""
    import soundfile
    from audiocraft.data.audio_utils import normalize_audio

    wav = normalize_audio(
        wav[None] if wav.dim() == 1 else wav,
        sample_rate=sample_rate,
        stem_name=str(stem_name),
        **normalization,
    )
    soundfile.write(f"{stem_name}.wav", wav.T.numpy(), sample_rate, subtype="PCM_16")


def synthesize_metavoice(spec, request):
    (audio,) = batch_metavoice(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_metavoice.batch = batch_metavoice
