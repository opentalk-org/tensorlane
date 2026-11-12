import sys
import unittest
from types import ModuleType, SimpleNamespace
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import fish_15
from examples.speech.models.fish_15 import batch_fish_15, synthesize_fish_15

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"max_new_tokens": 12, "temperature": 0.9}}
WIDTH, HEADS, KEY_HEADS, SIZE, BOOKS, CODES = 16, 4, 2, 4, 3, 16
# Tokens: a letter, the end of a message, a role, the voice mark, then the codes.
END, ROLE, VOICE, FIRST_CODE, VOCABULARY = 20, 21, 22, 24, 40
DRAWS = VOCABULARY + (BOOKS - 1) * CODES


def frames_of(text):
    return [[ord(letter) % 20, 0, 0, 0] for letter in text]


def encode_tokens(tokenizer, string, device, prompt_tokens=None, num_codebooks=BOOKS):
    """A text as the user says it, then the voice's answer: the reference's codes, or its opening."""
    frames = [[ROLE, 0, 0, 0], *frames_of(string.strip()), [END, 0, 0, 0], [ROLE, 0, 0, 0], [VOICE, 0, 0, 0]]
    if prompt_tokens is not None:
        frames += [[FIRST_CODE + int(codes[0]), *codes.tolist()] for codes in prompt_tokens.T]
        frames.append([END, 0, 0, 0])
    return torch.tensor(frames, dtype=torch.int).T


class Conversation:
    def __init__(self, messages):
        self.messages = messages

    def encode_for_inference(self, tokenizer, num_codebooks):
        frames = []
        for message in self.messages:
            frames += [[ROLE, 0, 0, 0], *(frame for part in message.parts for frame in frames_of(part.text))]
            frames.append([END, 0, 0, 0])
        return torch.tensor(frames, dtype=torch.int).T


def fish_modules():
    names = "fish_speech.conversation", "fish_speech.text", "fish_speech.tokenizer", "tools.llama.generate"
    modules = {name: ModuleType(name) for name in names}
    modules["fish_speech.conversation"].Conversation = Conversation
    modules["fish_speech.conversation"].Message = lambda role, parts, cal_loss: SimpleNamespace(parts=parts)
    modules["fish_speech.conversation"].TextPart = lambda text: SimpleNamespace(text=text)
    # A sentence a chunk.
    modules["fish_speech.text"].split_text = lambda text, length: [part for part in text.split("|") if part]
    modules["fish_speech.tokenizer"].IM_END_TOKEN = "<|im_end|>"
    modules["tools.llama.generate"].encode_tokens = encode_tokens
    return modules


class Block(torch.nn.Module):
    def __init__(self):
        super().__init__()
        self.attention = attention = torch.nn.Module()
        attention.n_head, attention.n_local_heads, attention.head_dim = HEADS, KEY_HEADS, SIZE
        attention.wqkv = torch.nn.Linear(WIDTH, (HEADS + 2 * KEY_HEADS) * SIZE)
        attention.wo = torch.nn.Linear(HEADS * SIZE, WIDTH)
        self.attention_norm, self.ffn_norm = torch.nn.LayerNorm(WIDTH), torch.nn.LayerNorm(WIDTH)
        self.feed_forward = torch.nn.Sequential(torch.nn.Linear(WIDTH, WIDTH), torch.nn.SiLU())

    def forward(self, x, turn):
        """A whole sequence, [positions, width], each position attending to those before it."""
        attention = self.attention
        parts = attention.wqkv(self.attention_norm(x)).split(
            [HEADS * SIZE, KEY_HEADS * SIZE, KEY_HEADS * SIZE], dim=-1
        )
        query, key, value = (part.view(len(x), -1, SIZE).transpose(0, 1) for part in parts)
        query, key = turned(query, turn), turned(key, turn)
        key, value = key.repeat_interleave(2, dim=0), value.repeat_interleave(2, dim=0)
        ahead = torch.full((len(x), len(x)), -torch.inf).triu(1)
        weights = torch.softmax(query @ key.transpose(1, 2) / SIZE**0.5 + ahead, dim=-1)
        x = x + attention.wo((weights @ value).transpose(0, 1).reshape(len(x), -1))
        return x + self.feed_forward(self.ffn_norm(x))


def turned(x, turn):
    pairs = x.reshape(*x.shape[:-1], -1, 2)
    out = [
        pairs[..., 0] * turn[..., 0] - pairs[..., 1] * turn[..., 1],
        pairs[..., 1] * turn[..., 0] + pairs[..., 0] * turn[..., 1],
    ]
    return torch.stack(out, dim=-1).flatten(-2)


def turns(positions):
    angles = torch.arange(positions)[:, None] * torch.tensor([0.5, 0.05])
    return torch.stack([angles.cos(), angles.sin()], dim=-1)


class Transformer(torch.nn.Module):
    """Fish Speech 1.5's two transformers with small parts. `end` is added to the logit that ends a take."""

    config = SimpleNamespace(
        vocab_size=VOCABULARY,
        num_codebooks=BOOKS,
        codebook_size=CODES,
        max_seq_len=400,
        tie_word_embeddings=False,
    )
    tokenizer = SimpleNamespace(
        get_token_id=lambda token: {"<|im_end|>": END}[token],
        semantic_begin_id=FIRST_CODE,
        semantic_end_id=FIRST_CODE + CODES - 1,
    )

    def __init__(self, end=3.0):
        super().__init__()
        torch.manual_seed(0)
        self.embeddings = torch.nn.Embedding(VOCABULARY, WIDTH)
        self.codebook_embeddings = torch.nn.Embedding(BOOKS * CODES, WIDTH)
        self.layers, self.norm = torch.nn.ModuleList([Block(), Block()]), torch.nn.LayerNorm(WIDTH)
        self.output, self.fast_project_in = torch.nn.Linear(WIDTH, VOCABULARY), torch.nn.Linear(WIDTH, WIDTH)
        self.fast_embeddings = torch.nn.Embedding(CODES, WIDTH)
        self.fast_layers, self.fast_norm = torch.nn.ModuleList([Block(), Block()]), torch.nn.LayerNorm(WIDTH)
        self.fast_output = torch.nn.Linear(WIDTH, CODES)
        for parameter in self.parameters():
            torch.nn.init.normal_(parameter, std=0.6)
        with torch.no_grad():
            self.output.bias[END] = end
        self.freqs_cis, self.fast_freqs_cis = turns(self.config.max_seq_len), turns(BOOKS)

    def alone(self, prompt, generator, frames=12, temperature=0.9, top_p=0.7, penalty=1.2):
        """The frames one prompt is answered with by `generate`'s rule, reading the whole
        sequence at every frame: [1 + codebooks, frames]."""
        sequence, made = prompt.T, []
        # The frames after the first, which the penalty looks back at.
        previous = torch.zeros(BOOKS + 1, frames + fish_15.REPEAT_WINDOW, dtype=torch.long)
        for step in range(frames):
            if step % fish_15.CHECK == 0:
                noise = torch.empty(fish_15.CHECK, DRAWS).exponential_(generator=generator)
            draws, last = noise[step % fish_15.CHECK], step - 1
            window = None
            if step:
                start = max(0, last - fish_15.REPEAT_WINDOW)
                window = previous[:, start : start + fish_15.REPEAT_WINDOW]
            books = torch.arange(BOOKS) * CODES
            code = (sequence[:, :1] >= FIRST_CODE) & (sequence[:, :1] < FIRST_CODE + CODES)
            x = (
                self.embeddings(sequence[:, 0])
                + self.codebook_embeddings(sequence[:, 1:] + books).sum(1) * code
            )
            for block in self.layers:
                x = block(x, self.freqs_cis[: len(x)])
            look = (lambda row: None) if window is None else (lambda row: window[row])  # noqa: B023
            token = sample(
                self.output(self.norm(x[-1])), look(0), draws[:VOCABULARY], temperature, top_p, penalty
            )
            codes, inputs = [min(max(token - FIRST_CODE, 0), CODES - 1)], [self.fast_project_in(x[-1])]
            for book in range(1, BOOKS):
                inputs.append(self.fast_embeddings(torch.tensor(codes[-1])))
                x = torch.stack(inputs)
                for block in self.fast_layers:
                    x = block(x, self.fast_freqs_cis[: len(x)])
                first = VOCABULARY + (book - 1) * CODES
                logits = self.fast_output(self.fast_norm(x[-1]))
                codes.append(
                    sample(logits, look(book + 1), draws[first : first + CODES], temperature, top_p, penalty)
                )
            made.append([token, *codes])
            sequence = torch.cat([sequence, torch.tensor([made[-1]])])
            if step:
                previous[:, last] = torch.tensor(made[-1])
                if token == END:
                    break
        return torch.tensor(made).T


def sample(logits, previous, noise, temperature, top_p, penalty):
    """Upstream's `sample`, drawing with `noise`."""
    logits = logits.clone()
    if previous is not None:
        score = logits[previous]
        logits[previous] = torch.where(score < 0, score * penalty, score / penalty)
    ordered, ids = torch.sort(logits, descending=True)
    left_out = torch.softmax(ordered, dim=-1).cumsum(-1) > top_p
    left_out[0] = False
    logits[ids[left_out]] = -torch.inf
    return int(torch.argmax(torch.softmax(logits / temperature, dim=-1) / noise))


class Codec:
    """A frame decodes to 4 samples, its first code."""

    device = "cpu"
    spec_transform = SimpleNamespace(sample_rate=44100)

    def decode(self, indices, feature_lengths):
        assert int(feature_lengths[0]) == indices.shape[2]
        return (indices[:, 0].repeat_interleave(4, dim=1).to(torch.float64) / CODES)[None], None


def reference_codes(codec, path):
    """A recording is as many frames as its path is long."""
    torch.manual_seed(len(path))
    return torch.randint(0, CODES, (BOOKS, len(path)))


def request(text, seed=43, reference="/ref.wav"):
    voice = Voice(reference_audio=reference, reference_text="Original.")
    return SynthesisRequest(text, "pl", voice, seed, "test")


class Fish15Tests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.dict(sys.modules, fish_modules()))
        self.enterContext(torch.no_grad())
        self.encode = self.enterContext(
            patch.object(fish_15, "_reference_codes", side_effect=reference_codes)
        )
        # The penalty looks back at fewer frames than a take makes.
        self.enterContext(patch.object(fish_15, "REPEAT_WINDOW", 5))

    def batch(self, model, requests, spec=SPEC):
        with patch.object(fish_15, "load_fish_15", return_value=(model, Codec())) as load:
            outputs = batch_fish_15(spec, requests)
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        return outputs

    def expected(self, model, text, seed, reference):
        """The samples of a take whose chunks are generated one by one, as `generate_long`
        does, or None at the cap."""
        system = Conversation([SimpleNamespace(parts=[SimpleNamespace(text="Speak out the provided text.")])])
        opening = []
        if reference:
            codes = reference_codes(None, reference)
            opening = [
                system.encode_for_inference(None, BOOKS),
                encode_tokens(None, "Original.", "cpu", codes),
            ]
        said, spoken = [], []
        for chunk, part in enumerate(part for part in text.split("|") if part):
            said.append(encode_tokens(None, part, "cpu"))
            generator = torch.Generator().manual_seed(seed + fish_15.CHUNK_SEED * chunk)
            said.append(model.alone(torch.cat(opening + said, dim=1), generator))
            # The chunk's first frame is left out, the one that ends it is not.
            spoken.append(said[-1][1:, 1:])
        if any(codes.shape[1] >= 11 for codes in spoken):
            return None
        return torch.cat(spoken, dim=1)[0].repeat_interleave(4).numpy() / CODES if spoken else np.zeros(0)

    def assert_as_alone(self, model, takes, outputs):
        """Each take, (text, seed, reference), is the one generated alone; their lengths differ."""
        lengths = set()
        for (text, seed, reference), audio in zip(takes, outputs, strict=True):
            expected = self.expected(model, text, seed, reference)
            if expected is None:
                self.assertIsInstance(audio, GenerationLimitError)
                continue
            lengths.add(len(expected))
            self.assertEqual((audio.sample_rate, audio.samples.dtype), (44100, np.float32))
            np.testing.assert_allclose(audio.samples, expected)
        self.assertGreater(len(lengths), 3)

    def test_takes_of_different_lengths_are_generated_as_alone(self):
        model = Transformer()
        takes = [
            ("One.", 43, "/a"),
            ("A longer text here.", 44, "/ref.wav"),
            ("Mid one.", 45, None),
            ("Then.", 46, "/a"),
        ]
        takes += [(f"Text {at}.", 50 + at, "/ref.wav") for at in range(8)]
        with patch.object(fish_15, "WINDOW", 4), patch.object(fish_15, "CHECK", 4):
            outputs = self.batch(model, [request(text, seed, reference) for text, seed, reference in takes])
            self.assert_as_alone(model, takes, outputs)
        self.assertEqual({call.args[1] for call in self.encode.call_args_list}, {"/a", "/ref.wav"})

    def test_more_takes_than_rows_are_generated_in_groups(self):
        model = Transformer()
        takes = [(f"Text {at}.", 50 + at, "/ref.wav") for at in range(7)]
        with (
            patch.object(fish_15, "ROWS", 3),
            patch.object(fish_15, "_frames", wraps=fish_15._frames) as frames,
        ):
            outputs = self.batch(model, [request(text, seed, reference) for text, seed, reference in takes])
        self.assertEqual([len(call.args[1]) for call in frames.call_args_list], [3, 3, 1])
        self.assert_as_alone(model, takes, outputs)

    def test_a_chunk_is_read_after_the_chunks_before_it_and_their_answers(self):
        model = Transformer()
        takes = [("Hello.|Good day.|Bye.", 47, "/ref.wav"), ("One.", 43, "/a"), ("Two.|Three.", 44, None)]
        takes += [(f"Text {at}.", 50 + at, "/ref.wav") for at in range(2)]
        outputs = self.batch(model, [request(text, seed, reference) for text, seed, reference in takes])
        self.assert_as_alone(model, takes, outputs)

    def test_a_take_that_does_not_end_fails_at_the_cap(self):
        capped, also = self.batch(Transformer(end=-1e9), [request("One."), request("Two.", 44)])
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIsInstance(also, GenerationLimitError)

    def test_a_text_without_a_chunk_returns_no_audio(self):
        empty, good = self.batch(Transformer(), [request("|"), request("One.")])
        self.assertIs(type(empty), RuntimeError)
        np.testing.assert_allclose(good.samples, self.expected(Transformer(), "One.", 43, "/ref.wav"))

    def test_a_take_that_fails_does_not_stop_the_others(self):
        model = Transformer()
        voice = Voice(reference_audio="/ref.wav")
        failed, good = self.batch(model, [SynthesisRequest("One.", "pl", voice, 43, "test"), request("One.")])
        self.assertIsInstance(failed, AttributeError)
        np.testing.assert_allclose(good.samples, self.expected(model, "One.", 43, "/ref.wav"))

    def test_a_failure_of_the_device_is_raised(self):
        self.encode.side_effect = RuntimeError("CUDA error: device-side assert triggered")
        with self.assertRaisesRegex(RuntimeError, "CUDA error"):
            self.batch(Transformer(), [request("One.")])

    def test_a_checkpoint_reaches_the_loader(self):
        spec = {**SPEC, "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.object(fish_15, "load_fish_15", return_value=(Transformer(), Codec())) as load,
            patch.object(fish_15, "checkpoint_file", return_value="/weights.pth") as fetch,
        ):
            batch_fish_15(spec, [])
        self.assertEqual(fetch.call_args.args, (spec,))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/weights.pth"))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(fish_15, "batch_fish_15", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_fish_15(SPEC, request("One."))
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_fish_15.batch, batch_fish_15)


if __name__ == "__main__":
    unittest.main()
