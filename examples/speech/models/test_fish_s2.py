import re
import sys
import unittest
from dataclasses import dataclass, field
from types import ModuleType, SimpleNamespace
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import fish_s2
from examples.speech.models.fish_s2 import batch_fish_s2, synthesize_fish_s2

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"max_new_tokens": 12, "top_k": 5}}
WIDTH, HEADS, KEY_HEADS, SIZE, BOOKS, CODES = 16, 4, 2, 4, 3, 16
# Tokens: a letter, the end of a message, a role, the voice mark, then the codes.
END, ROLE, VOICE, FIRST_CODE, VOCABULARY = 20, 21, 22, 24, 40


@dataclass
class TextPart:
    text: str


@dataclass
class VQPart:
    codes: torch.Tensor


@dataclass
class Message:
    role: str
    parts: list = field(default_factory=list)
    modality: str | None = None
    add_im_end: bool = True


@dataclass
class Conversation:
    messages: list

    def append(self, message):
        self.messages.append(message)

    def encode_for_inference(self, tokenizer, num_codebooks):
        frames = []
        for message in self.messages:
            frames.append([ROLE, 0, 0, 0])
            frames += [[VOICE, 0, 0, 0]] * (message.modality == "voice")
            for part in message.parts:
                if isinstance(part, TextPart):
                    frames += [[ord(letter) % 20, 0, 0, 0] for letter in part.text]
                else:
                    frames += [[FIRST_CODE + int(codes[0]), *codes.tolist()] for codes in part.codes.T]
            frames += [[END, 0, 0, 0]] * message.add_im_end
        return torch.tensor(frames).T, None, None


def split_text_by_speaker(text):
    return [turn for turn in re.split(r"(?=<\|speaker:\d+\|>)", text) if turn.startswith("<|speaker")]


def fish_modules():
    names = (
        "content_sequence",
        "conversation",
        "tokenizer",
        "models.text2semantic.inference",
        "models.text2semantic.errors",
    )
    modules = {f"fish_speech.{name}": ModuleType(f"fish_speech.{name}") for name in names}
    modules["fish_speech.content_sequence"].TextPart = TextPart
    modules["fish_speech.content_sequence"].VQPart = VQPart
    modules["fish_speech.conversation"].Conversation = Conversation
    modules["fish_speech.conversation"].Message = Message
    modules["fish_speech.tokenizer"].IM_END_TOKEN = "<|im_end|>"
    modules["fish_speech.models.text2semantic.errors"].InvalidInputError = ValueError
    inference = modules["fish_speech.models.text2semantic.inference"]
    inference.split_text_by_speaker = split_text_by_speaker
    # One turn a chunk.
    inference.group_turns_into_batches = lambda turns, max_speakers, max_bytes: list(turns)
    return modules


class Block(torch.nn.Module):
    def __init__(self):
        super().__init__()
        self.attention = attention = torch.nn.Module()
        attention.n_head, attention.n_local_heads, attention.head_dim = HEADS, KEY_HEADS, SIZE
        attention.attention_qk_norm = True
        attention.wqkv = torch.nn.Linear(WIDTH, (HEADS + 2 * KEY_HEADS) * SIZE)
        attention.wo = torch.nn.Linear(HEADS * SIZE, WIDTH)
        attention.q_norm, attention.k_norm = torch.nn.LayerNorm(SIZE), torch.nn.LayerNorm(SIZE)
        self.attention_norm, self.ffn_norm = torch.nn.LayerNorm(WIDTH), torch.nn.LayerNorm(WIDTH)
        self.feed_forward = torch.nn.Sequential(torch.nn.Linear(WIDTH, WIDTH), torch.nn.SiLU())

    def forward(self, x, turn):
        """A whole sequence, [positions, width], each position attending to those before it."""
        attention = self.attention
        parts = attention.wqkv(self.attention_norm(x)).split(
            [HEADS * SIZE, KEY_HEADS * SIZE, KEY_HEADS * SIZE], dim=-1
        )
        query, key, value = (part.view(len(x), -1, SIZE).transpose(0, 1) for part in parts)
        query, key = turned(attention.q_norm(query), turn), turned(attention.k_norm(key), turn)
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
    """S2-Pro's two transformers with small parts. `end` is added to the logit that ends a take."""

    config = SimpleNamespace(
        vocab_size=VOCABULARY,
        num_codebooks=BOOKS,
        codebook_size=CODES,
        semantic_begin_id=FIRST_CODE,
        semantic_end_id=FIRST_CODE + CODES - 1,
        max_seq_len=2048 + 200,
        scale_codebook_embeddings=True,
        tie_word_embeddings=False,
        norm_fastlayer_input=True,
    )
    tokenizer = SimpleNamespace(get_token_id=lambda token: {"<|im_end|>": END}[token])

    def __init__(self, end=-2.0):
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

    def alone(self, prompt, generator, frames=12, top_k=5, temperature=0.7, top_p=0.7):
        """The codes of one prompt by S2-Pro's rule, reading the whole sequence at every
        frame, or None at the cap."""
        prompt, recent, made = prompt.T, [], []
        for _ in range(frames):
            noise = torch.rand(BOOKS + 1, top_k, generator=generator)
            books = torch.arange(BOOKS) * CODES
            code = (prompt[:, :1] >= FIRST_CODE) & (prompt[:, :1] < FIRST_CODE + CODES)
            x = self.embeddings(prompt[:, 0]) + self.codebook_embeddings(prompt[:, 1:] + books).sum(1) * code
            x = torch.where(code, x / (BOOKS + 1) ** 0.5, x)
            for block in self.layers:
                x = block(x, self.freqs_cis[: len(x)])
            state = self.norm(x[-1])
            logits = self.output(state)
            logits[:END] = logits[END + 1 : FIRST_CODE] = -torch.inf
            token = sample(logits, noise[0], top_k, temperature, top_p)
            if token in recent[-10:] and token >= FIRST_CODE:
                token = sample(logits, noise[1], top_k, 1.0, 0.9)
            if made:
                recent.append(token)
            if token == END:
                return torch.tensor(made).reshape(-1, BOOKS).T
            codes, inputs = [token - FIRST_CODE], [self.fast_project_in(state)]
            for book in range(1, BOOKS):
                inputs.append(self.fast_embeddings(torch.tensor(codes[-1])))
                x = torch.stack(inputs)
                for block in self.fast_layers:
                    x = block(x, self.fast_freqs_cis[: len(x)])
                codes.append(
                    sample(
                        self.fast_output(self.fast_norm(x[-1])), noise[book + 1], top_k, temperature, top_p
                    )
                )
            made.append(codes)
            prompt = torch.cat([prompt, torch.tensor([[token, *codes]])])
        return None


def sample(logits, noise, top_k, temperature, top_p):
    """Upstream's `sample`, drawing among the `top_k` most likely with `noise`."""
    ordered, ids = torch.sort(logits, descending=True)
    left_out = (torch.softmax(ordered, dim=-1).cumsum(-1) > top_p) | (torch.arange(len(ids)) >= top_k)
    left_out[0] = False
    likely = torch.softmax(ordered.masked_fill(left_out, -torch.inf) / temperature, dim=-1)
    return int(ids[torch.argmax(likely[:top_k] / -torch.log(noise))])


class Model:
    """A recording is as many frames as its path is long; a frame decodes to 4 samples, its first code."""

    sample_rate = 44100

    def __init__(self, end=-2.0):
        self.transformer, self.encoded = Transformer(end), []

    def encode(self, path):
        self.encoded.append(path)
        torch.manual_seed(len(path))
        return torch.randint(0, CODES, (BOOKS, len(path)))

    def decode(self, codes):
        return codes[0].repeat_interleave(4).to(torch.float64) / CODES

    def prompt(self, texts, reference="/ref.wav", transcript="Original.", answers=()):
        again, self.encoded = self.encoded, []
        if reference:
            parts = [TextPart("convert the provided text to speech reference to the following:\n\nText:\n")]
            parts += [
                TextPart(f"<|speaker:0|>{transcript}"),
                TextPart("\n\nSpeech:\n"),
                VQPart(self.encode(reference)),
            ]
        else:
            parts = [TextPart("convert the provided text to speech")]
        self.encoded = again
        messages = [Message("system", parts)]
        for at, text in enumerate(texts):
            messages.append(Message("user", [TextPart(text)]))
            if at < len(answers):
                messages.append(Message("assistant", [VQPart(answers[at])], modality="voice"))
        messages.append(Message("assistant", [], modality="voice", add_im_end=False))
        return Conversation(messages).encode_for_inference(None, BOOKS)[0]


def request(text, seed=43, reference="/ref.wav"):
    voice = Voice(reference_audio=reference, reference_text="Original.")
    return SynthesisRequest(text, "pl", voice, seed, "test")


class FishS2Tests(unittest.TestCase):
    def setUp(self):
        fish_s2._reference_codes.cache_clear()
        modules = patch.dict(sys.modules, fish_modules())
        modules.start()
        self.addCleanup(modules.stop)
        gradients = torch.no_grad()
        gradients.__enter__()
        self.addCleanup(gradients.__exit__, None, None, None)

    def batch(self, model, requests, spec=SPEC):
        with patch.object(fish_s2, "load_fish_s2", return_value=model) as load:
            outputs = batch_fish_s2(spec, requests)
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        return outputs

    def expected(self, model, texts, seed, **voice):
        """The samples of a take whose chunks are generated one by one, or None at the cap."""
        spoken, answers = [], []
        for chunk, text in enumerate(texts):
            generator = torch.Generator().manual_seed(seed + fish_s2.CHUNK_SEED * chunk)
            codes = model.transformer.alone(
                model.prompt([*spoken, text], answers=answers, **voice), generator
            )
            if codes is None:
                return None
            # A chunk that ends before its first frame is left out.
            if codes.shape[1]:
                spoken.append(text)
                answers.append(codes)
        return model.decode(torch.cat(answers, dim=1)).numpy() if answers else np.zeros(0)

    def assert_as_alone(self, model, takes, outputs):
        """Each take, (text, seed, reference), is the one generated alone; their lengths differ."""
        lengths = set()
        for (text, seed, reference), audio in zip(takes, outputs, strict=True):
            expected = self.expected(model, [text], seed, reference=reference)
            if expected is None:
                self.assertIsInstance(audio, GenerationLimitError)
                continue
            lengths.add(len(expected))
            if not len(expected):
                self.assertIs(type(audio), RuntimeError)
                continue
            self.assertEqual((audio.sample_rate, audio.samples.dtype), (44100, np.float32))
            np.testing.assert_allclose(audio.samples, expected)
        self.assertGreater(len(lengths), 2)

    def test_takes_of_different_lengths_are_generated_as_alone(self):
        model = Model()
        takes = [
            ("One.", 43, "/a"),
            ("A longer text here.", 44, "/ref.wav"),
            ("Mid one.", 45, None),
            ("Then.", 46, "/a"),
        ]
        takes += [(f"Text {at}.", 50 + at, "/ref.wav") for at in range(6)]
        outputs = self.batch(model, [request(text, seed, reference) for text, seed, reference in takes])
        self.assert_as_alone(model, takes, outputs)
        # A recording is encoded once.
        self.assertEqual(sorted(model.encoded), ["/a", "/ref.wav"])

    def test_takes_whose_caches_do_not_fit_together_are_generated_in_smaller_groups(self):
        model = Model()
        takes = [(f"Text {at}.", 50 + at, "/ref.wav") for at in range(7)]
        with (
            patch.object(fish_s2, "WINDOW", 4),
            patch.object(fish_s2, "POSITIONS", 3 * 140),
            patch.object(fish_s2, "_codes", wraps=fish_s2._codes) as codes,
        ):
            outputs = self.batch(model, [request(text, seed, reference) for text, seed, reference in takes])
        # A prompt is 124 positions and its text is expected to speak 14 frames; the cache grows 4 at a time.
        self.assertEqual([len(call.args[1]) for call in codes.call_args_list], [3, 3, 1])
        self.assert_as_alone(model, takes, outputs)

    def test_a_group_holds_the_positions_of_the_takes_still_speaking(self):
        def sizes(*frames, prompt=500):
            prompts = [torch.zeros(BOOKS + 1, prompt)] * len(frames)
            return [len(group) for group in fish_s2._groups(range(len(frames)), prompts, frames)]

        # 16 takes of 768 positions; of 1024, 12; of 1280, 9; of 1536, 8.
        self.assertEqual(sizes(*[200] * 20), [16, 4])
        self.assertEqual(sizes(*[200] * 12, *[400] * 2, *[700] * 2), [16])
        self.assertEqual(sizes(*[200] * 3, *[400] * 13), [15, 1])
        self.assertEqual(sizes(*[700] * 20), [9, 9, 2])
        self.assertEqual(sizes(*[1000] * 20), [8, 8, 4])
        self.assertEqual(sizes(10, 10, 1000, 1000, prompt=12000), [1, 1, 1, 1])
        # A longer prompt moves every take of its group.
        prompts = [torch.zeros(BOOKS + 1, size) for size in [500] * 15 + [600]]
        self.assertEqual([len(group) for group in fish_s2._groups(range(16), prompts, [200] * 16)], [15, 1])

    def test_a_take_that_does_not_end_fails_at_the_cap(self):
        capped, also = self.batch(Model(end=-1e9), [request("One."), request("Two.", 44)])
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIsInstance(also, GenerationLimitError)

    def test_the_turns_of_several_speakers_are_spoken_one_after_the_other(self):
        model = Model()
        text = "<|speaker:0|>Hello.<|speaker:1|>Good day."
        several, one = self.batch(model, [request(text, 47), request("One.", 43)])
        expected = self.expected(model, ["<|speaker:0|>Hello.", "<|speaker:1|>Good day."], 47)
        np.testing.assert_allclose(several.samples, expected)
        np.testing.assert_allclose(one.samples, self.expected(model, ["One."], 43))

    def test_a_take_that_fails_does_not_stop_the_others(self):
        model = Model()
        long, good = self.batch(model, [request("x" * 200), request("One.")])
        self.assertIn("Prompt is too long", str(long))
        np.testing.assert_allclose(good.samples, self.expected(model, ["One."], 43))

    def test_a_failure_of_the_device_is_raised(self):
        model = Model()
        model.decode = lambda codes: 1 / 0
        (failed,) = self.batch(model, [request("One.")])
        self.assertIsInstance(failed, ZeroDivisionError)

        def broken(path):
            raise RuntimeError("CUDA error: device-side assert triggered")

        model.encode = broken
        with self.assertRaisesRegex(RuntimeError, "CUDA error"):
            self.batch(model, [request("One.", reference="/other.wav")])

    def test_a_checkpoint_reaches_the_loader(self):
        spec = {**SPEC, "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.object(fish_s2, "load_fish_s2", return_value=Model()) as load,
            patch.object(fish_s2, "checkpoint_file", return_value="/weights.safetensors") as fetch,
        ):
            batch_fish_s2(spec, [])
        self.assertEqual(fetch.call_args.args, (spec,))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/weights.safetensors"))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(fish_s2, "batch_fish_s2", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_fish_s2(SPEC, request("One."))
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_fish_s2.batch, batch_fish_s2)


if __name__ == "__main__":
    unittest.main()
