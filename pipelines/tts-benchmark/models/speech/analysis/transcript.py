"""Speech recognition with token timestamps: Parakeet TDT, batched on one device from samples to tokens.

`Parakeet.predict` takes waveforms or audio files of any length and returns one `Transcript` per item. Audio
longer than `window_s` is cut into windows that overlap by `overlap_s`; every window is transcribed on its
own and neighbours are joined at a word both of them heard. The model has no long-form method in
`transformers` (NeMo's local attention is not ported), so windows are this node's long-form method.

All windows of a call are sorted by length and packed into batches of at most `batch_s` seconds of padded
audio. A batch is resampled, turned into log-mel features, encoded and decoded on the device; the TDT greedy
search advances every row of the batch in one loop of tensor steps.
"""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import torch

from .arrays import checked
from .waveforms import Resampler, Waveform, cpu_quota, open_source

RATE = 16000
HOP = 160
SUBSAMPLING = 8
FRAME_S = HOP / RATE * SUBSAMPLING
"""One encoder frame, the unit of every timestamp: 80 ms."""

PUNCTUATION = ("?", "'", "¡", "¿", "-", ":", ",", "%", "/", ".", "!")
MAX_SYMBOLS_PER_FRAME = 10
CHUNK = 16
"""Decoder steps between two checks of the host."""


@dataclass(frozen=True)
class TranscribeConfig:
    model: str = "nvidia/parakeet-tdt-0.6b-v3"
    revision: str = "541d1f99c6b0c3cd0b11a95167540bb8edefd82b"
    device: str = "cuda"
    batch_s: int = 1200
    """Padded audio in one batch, in seconds: rows times the longest row."""
    window_s: int = 60
    overlap_s: int = 10


@dataclass
class Token:
    token: str
    start: float
    end: float


@dataclass
class Transcript:
    status: str
    """`ok` or `error`."""
    text: str | None = None
    tokens: list[Token] | None = None
    error: str | None = None


def log_mel(wave, lengths, filters):
    """Parakeet's features of zero-padded 16 kHz rows: (rows x frames x mels), frames of each row.

    Each row is normalized over its own frames, and frames past a row's end are zero, so padding
    changes nothing.
    """
    emphasized = torch.cat([wave[:, :1], wave[:, 1:] - 0.97 * wave[:, :-1]], dim=1)
    inside = torch.arange(wave.shape[1], device=wave.device) < lengths[:, None]
    spectrum = torch.stft(
        emphasized * inside,
        512,
        hop_length=HOP,
        win_length=400,
        window=torch.hann_window(400, periodic=False, device=wave.device),
        return_complex=True,
        pad_mode="constant",
    )
    mel = torch.log(filters @ torch.view_as_real(spectrum).pow(2).sum(-1) + 2**-24).transpose(1, 2)
    frames = lengths // HOP
    mask = (torch.arange(mel.shape[1], device=wave.device) < frames[:, None])[:, :, None]
    mel = mel * mask
    mean = mel.sum(1, keepdim=True) / frames[:, None, None]
    variance = ((mel - mean).pow(2) * mask).sum(1, keepdim=True) / (frames[:, None, None] - 1)
    return (mel - mean) / (variance.sqrt() + 1e-5) * mask, frames


def encode(model, features, mask):
    """`model.get_audio_features(features, mask)`: projected encoder frames and their count per row.

    The same layers as `transformers`, with three changes that keep every value: positions are
    projected once for the batch, not once per row; the convolution module's pointwise convolutions
    are matrix products; and cuDNN is off, since it plans every new input shape on the host for
    longer than the batch runs on the GPU.
    """
    encoder = model.encoder
    with torch.backends.cudnn.flags(enabled=False):
        hidden = encoder.subsampling(features, mask) * encoder.input_scale
    valid = encoder._get_output_attention_mask(mask, target_length=hidden.shape[1])
    positions = encoder.encode_positions(hidden[:1])
    pairs = (valid[:, None, :] & valid[:, :, None])[:, None]
    for layer in encoder.layers:
        hidden = hidden + 0.5 * layer.feed_forward1(layer.norm_feed_forward1(hidden))
        hidden = hidden + attend(layer.self_attn, layer.norm_self_att(hidden), positions, pairs)
        hidden = hidden + convolve(layer.conv, layer.norm_conv(hidden), valid)
        hidden = hidden + 0.5 * layer.feed_forward2(layer.norm_feed_forward2(hidden))
        hidden = layer.norm_out(hidden)
    return model.encoder_projector(hidden), valid.sum(-1)


def attend(attention, hidden, positions, pairs):
    """Relative-position self-attention (Transformer-XL terms a-d) of `ParakeetEncoderAttention`."""
    rows, length, _ = hidden.shape
    heads, size = attention.bias_u.shape

    def split(value):
        return value.view(rows, -1, heads, size).transpose(1, 2)

    query, key, value = (
        split(proj(hidden)) for proj in (attention.q_proj, attention.k_proj, attention.v_proj)
    )
    relative = attention.relative_k_proj(positions).view(1, -1, heads, size).permute(0, 2, 3, 1)
    scores = (query + attention.bias_v[:, None]) @ relative
    shifted = torch.nn.functional.pad(scores, (1, 0)).view(rows, heads, -1, length)[:, :, 1:]
    bias = shifted.reshape(rows, heads, length, -1)[..., :length] * attention.scaling
    bias = bias.masked_fill(~pairs, torch.finfo(bias.dtype).min)
    output = torch.nn.functional.scaled_dot_product_attention(
        query + attention.bias_u[:, None],
        key,
        value,
        attn_mask=bias,
        scale=attention.scaling,
    )
    return attention.o_proj(output.transpose(1, 2).reshape(rows, length, -1))


def convolve(module, hidden, valid):
    """`ParakeetEncoderConvolutionModule` with its pointwise convolutions as matrix products."""
    first, second = module.pointwise_conv1, module.pointwise_conv2
    hidden = torch.nn.functional.glu(
        torch.nn.functional.linear(hidden, first.weight[..., 0], first.bias), dim=-1
    )
    hidden = hidden.masked_fill(~valid[:, :, None], 0.0).transpose(1, 2)
    with torch.backends.cudnn.flags(enabled=False):
        hidden = module.activation(module.norm(module.depthwise_conv(hidden)))
    return torch.nn.functional.linear(hidden.transpose(1, 2), second.weight[..., 0], second.bias)


class Decoder:
    """The TDT prediction network and joint as float32 matrices, and greedy search over a batch."""

    def __init__(self, model):
        def matrix(weight):
            return weight.detach().float().t().contiguous()

        lstm = model.decoder.lstm
        self.embedding = model.decoder.embedding.weight.detach().float()
        self.layers = [
            (
                matrix(
                    torch.cat(
                        [
                            getattr(lstm, f"weight_ih_l{i}"),
                            getattr(lstm, f"weight_hh_l{i}"),
                        ],
                        dim=1,
                    )
                ),
                (getattr(lstm, f"bias_ih_l{i}") + getattr(lstm, f"bias_hh_l{i}")).detach().float(),
            )
            for i in range(lstm.num_layers)
        ]
        self.projector = (
            matrix(model.decoder.decoder_projector.weight),
            model.decoder.decoder_projector.bias.detach().float(),
        )
        self.head = (
            matrix(model.joint.head.weight),
            model.joint.head.bias.detach().float(),
        )
        self.vocabulary = model.config.vocab_size
        self.blank = model.config.blank_token_id
        self.start = model.generation_config.decoder_start_token_id

    def predict(self, token, hidden, cell):
        """One LSTM step for every row: the decoder output and the new state."""
        value, hidden_out, cell_out = self.embedding[token], [], []
        for (weight, bias), h, c in zip(self.layers, hidden, cell, strict=True):
            i, f, g, o = torch.addmm(bias, torch.cat([value, h], dim=1), weight).chunk(4, dim=1)
            c = torch.sigmoid(f) * c + torch.sigmoid(i) * torch.tanh(g)
            value = torch.sigmoid(o) * torch.tanh(c)
            hidden_out.append(value)
            cell_out.append(c)
        return (
            torch.addmm(self.projector[1], value, self.projector[0]),
            hidden_out,
            cell_out,
        )

    def greedy(self, frames, lengths):
        """Tokens of each row of `frames` (rows x time x size, `lengths` valid): ids, start frames, durations.

        Every step reads one frame per row and predicts a token and how many frames to skip. A row that
        predicts a token feeds it to its LSTM; a blank moves on at least one frame. A row stops at its
        length, and the loop when all have. Steps run in chunks that end with one check of the host;
        on CUDA the chunk is captured once per batch as a graph, since launching its kernels one by one
        costs more than running them. Steps after a row's end emit nothing.
        """
        rows = len(frames)
        zeros = [frames.new_zeros(rows, self.embedding.shape[1]) for _ in self.layers]
        output, hidden, cell = self.predict(torch.full_like(lengths, self.start), zeros, zeros)
        state = torch.stack([output, *hidden, *cell])
        time, repeats, active = (
            torch.zeros_like(lengths),
            torch.zeros_like(lengths),
            lengths > 0,
        )
        record = lengths.new_empty(CHUNK, 3, rows)
        index = torch.arange(rows, device=frames.device)

        def chunk():
            for step in record:
                self.step(frames, lengths, index, state, time, repeats, active, step)

        chunks = []
        if active.any():
            chunk()
            chunks.append(record.clone())
        run = chunk
        if chunks and frames.is_cuda:
            graph = torch.cuda.CUDAGraph()
            with torch.cuda.graph(graph):
                chunk()
            run = graph.replay
        while chunks and active.any():
            run()
            chunks.append(record.clone())
        if not chunks:
            return [np.zeros((3, 0), np.int64) for _ in range(rows)]
        steps = torch.cat(chunks).permute(1, 2, 0).cpu().numpy()
        return [steps[:, row, steps[0, row] >= 0] for row in range(rows)]

    def step(self, frames, lengths, index, state, time, repeats, active, record):
        """One greedy step of every row, in place: `state` (output, hidden, cell), `time`, `repeats`, `active`."""
        frame = frames[index, time.clamp(max=frames.shape[1] - 1)]
        logits = torch.addmm(self.head[1], torch.relu(frame + state[0]), self.head[0])
        token = logits[:, : self.vocabulary].argmax(-1)
        duration = logits[:, self.vocabulary :].argmax(-1)
        blank = token == self.blank
        # A token of no duration keeps its row on the frame; NeMo's limit of them moves it on.
        counted = torch.where(blank | (duration > 0), 0, repeats + 1)
        forced = counted >= MAX_SYMBOLS_PER_FRAME
        duration = duration.masked_fill((blank & (duration == 0)) | forced, 1)
        repeats.copy_(counted.masked_fill(forced, 0))
        emitted = active & ~blank
        record.copy_(torch.stack([token.masked_fill(~emitted, -1), time, duration]))
        layers = len(self.layers)
        output, hidden, cell = self.predict(token, state[1 : 1 + layers], state[1 + layers :])
        state.copy_(torch.where(emitted[None, :, None], torch.stack([output, *hidden, *cell]), state))
        time.add_(duration)
        active.logical_and_(time < lengths)


def join(left, right, begin, end, word_start):
    """One token array from two windows that overlap over frames [begin, end).

    Arrays are (ids, start frames, durations). The cut is the word start nearest the middle of the
    overlap that both windows put within a frame of each other, else each window's first word start
    from the middle on: never inside a word.
    """
    middle = (begin + end) // 2
    best = None
    for b in np.flatnonzero(word_start[right[0]] & (right[1] < end)):
        same = np.flatnonzero((left[0] == right[0, b]) & (np.abs(left[1] - right[1, b]) <= 1))
        if len(same) and (best is None or abs(right[1, b] - middle) < best[0]):
            best = abs(right[1, b] - middle), same[0], b
    if best is None:
        starts = np.flatnonzero(word_start[right[0]] & (right[1] >= middle))
        cut = right[1, starts[0]] if len(starts) else end
        ends = np.flatnonzero(word_start[left[0]] & (left[1] >= cut))
        return np.concatenate(
            [
                left[:, : ends[0] if len(ends) else left.shape[1]],
                right[:, starts[0] if len(starts) else right.shape[1] :],
            ],
            axis=1,
        )
    return np.concatenate([left[:, : best[1]], right[:, best[2] :]], axis=1)


class Parakeet:
    """`Parakeet().predict(items)`: one `Transcript` per waveform `(samples, rate)` or audio file path."""

    def __init__(
        self,
        device: str = "cpu",
        batch_seconds: int = 300,
        revision: str = "541d1f99c6b0c3cd0b11a95167540bb8edefd82b",
    ):
        config = TranscribeConfig(device=device, revision=revision, batch_s=batch_seconds)
        hop_s = config.window_s - config.overlap_s
        if not 0 < config.overlap_s < hop_s:
            raise ValueError("overlap_s must be positive and under half of window_s")
        if config.batch_s < config.window_s:
            raise ValueError("batch_s must hold one window")
        # Windows start on whole seconds: on a frame, and on a whole source sample at every integer rate.
        self.config, self.window, self.hop = (
            config,
            config.window_s * RATE,
            hop_s * RATE,
        )
        self.model = None
        self.pool = ThreadPoolExecutor(cpu_quota())

    def load(self):
        from transformers import AutoProcessor, ParakeetForTDT

        config = self.config
        processor = AutoProcessor.from_pretrained(config.model, revision=config.revision)
        model = ParakeetForTDT.from_pretrained(
            config.model,
            revision=config.revision,
            dtype=torch.float16 if config.device.startswith("cuda") else torch.float32,
        )
        self.bind(model.to(config.device).eval(), processor)

    def bind(self, model, processor):
        """Take the encoder, the decoder's matrices, the mel filters and the tokenizer of a loaded model."""
        device = self.config.device
        self.model = model
        self.decoder = Decoder(model)
        self.filters = processor.feature_extractor.mel_filters.to(device)
        self.tokenizer = processor.tokenizer
        pieces = self.tokenizer.convert_ids_to_tokens(list(range(model.config.vocab_size)))
        self.word_start = np.array([piece.startswith("▁") for piece in pieces])
        self.resampler = Resampler(RATE, device)

    def __call__(self, audio: list[bytes]) -> list[tuple[str, list[str], list[float], list[float]]]:
        return [
            (r.text, [t.token for t in r.tokens], [t.start for t in r.tokens], [t.end for t in r.tokens])
            for r in checked(audio, self.predict(audio))
        ]

    def predict(self, items: list[Waveform | str | Path]) -> list[Transcript]:
        if self.model is None:
            self.load()
        output: list[Transcript | None] = [None] * len(items)
        windows = []
        for i, item in enumerate(items):
            source = open_source(item)
            if isinstance(source, Exception):
                output[i] = failed(source)
                continue
            samples = self.resampler.frames(source)
            for start in range(0, max(samples - self.config.overlap_s * RATE, 1), self.hop):
                windows.append((i, source, start, min(start + self.window, samples)))
        # Two feature frames are the least the normalization needs; shorter audio has no speech to find.
        heard = [window for window in windows if window[3] - window[2] >= 2 * HOP]
        heard.sort(key=lambda window: window[2] - window[3])
        pieces = {i: [] for i, *_ in windows}
        with torch.inference_mode():
            for batch in self.batches(heard):
                for (i, _, start, _), tokens in zip(batch, self.run(batch), strict=True):
                    if isinstance(tokens, Exception):
                        output[i] = failed(tokens)
                    else:
                        tokens[1] += start // (HOP * SUBSAMPLING)
                        pieces[i].append((start, tokens))
        done = [i for i in pieces if output[i] is None]
        joined = [self.joined(sorted(pieces[i], key=lambda piece: piece[0])) for i in done]
        ids = [tokens[0].tolist() for tokens in joined]
        texts = self.tokenizer.batch_decode(ids, skip_special_tokens=True, group_tokens=False) if ids else []
        for i, tokens, text in zip(done, joined, texts, strict=True):
            output[i] = Transcript("ok", text, self.timed(tokens))
        return output

    def batches(self, windows):
        """Windows, longest first, in runs whose padded length stays within `batch_s`."""
        batch = []
        for window in windows:
            longest = batch[0][3] - batch[0][2] if batch else 0
            if batch and (len(batch) + 1) * longest > self.config.batch_s * RATE:
                yield batch
                batch = []
            batch.append(window)
        if batch:
            yield batch

    def run(self, batch):
        """Token arrays of a batch of windows; the error of a window that fails, alone, in its place."""
        try:
            return self.transcribed(batch)
        except (MemoryError, RuntimeError, ValueError, OSError) as error:
            if len(batch) == 1:
                return [error]
        # Out of memory: the halves run again, down to the window at fault.
        if self.config.device.startswith("cuda"):
            torch.cuda.empty_cache()
        half = len(batch) // 2
        return self.run(batch[:half]) + self.run(batch[half:])

    def transcribed(self, batch):
        wave, lengths, unread = self.resampler([window[1:] for window in batch], self.pool)
        features, frames = log_mel(wave, lengths, self.filters)
        mask = torch.arange(features.shape[1], device=features.device) < frames[:, None]
        encoded, encoded_frames = encode(self.model, features.to(self.model.dtype), mask)
        tokens = self.decoder.greedy(encoded.float(), encoded_frames)
        return [ValueError(unread[row]) if row in unread else tokens[row] for row in range(len(batch))]

    def joined(self, pieces):
        """The token array of one item from its windows in order (none: audio too short to hear)."""
        if not pieces:
            return np.zeros((3, 0), np.int64)
        tokens = pieces[0][1]
        for start, window in pieces[1:]:
            begin = start // (HOP * SUBSAMPLING)
            tokens = join(
                tokens,
                window,
                begin,
                begin + self.config.overlap_s * RATE // (HOP * SUBSAMPLING),
                self.word_start,
            )
        return tokens

    def timed(self, tokens) -> list[Token]:
        """Token texts with times in seconds; punctuation takes the end of the token before it."""
        from tokenizers.decoders import DecodeStream

        stream, output = DecodeStream(skip_special_tokens=True), []
        for token, start, duration in tokens.T.tolist():
            text = stream.step(self.tokenizer._tokenizer, token)
            if text is None:
                continue
            if text in PUNCTUATION and output:
                output.append(Token(text, output[-1].end, output[-1].end))
            else:
                output.append(Token(text, start * FRAME_S, (start + duration) * FRAME_S))
        return output


def failed(error: Exception) -> Transcript:
    return Transcript("error", error=f"{type(error).__name__}: {error}")
