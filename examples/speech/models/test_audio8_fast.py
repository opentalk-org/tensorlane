import sys
import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import audio8_fast
from examples.speech.models.audio8_fast import batch_audio8_fast, synthesize_audio8_fast

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"max_new_tokens": 12, "top_k": 5}}
WIDTH, HEADS, KEY_HEADS, SIZE, BOOKS, CODES, RECENT = 16, 4, 2, 4, 3, 16, 3
# Tokens: a letter, the end of the answer, a role, then the codes.
END, ROLE, FIRST_CODE, VOCABULARY = 20, 21, 24, 41


class Block(torch.nn.Module):
    def __init__(self):
        super().__init__()
        self.attention = attention = torch.nn.Module()
        attention.n_head, attention.n_local_heads, attention.head_dim = HEADS, KEY_HEADS, SIZE
        attention.qk_norm = False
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


class Model(torch.nn.Module):
    """Audio8's two transformers with small parts. `end` is added to the logit that ends a
    take. A recording is a tenth as many frames as it has samples; a frame decodes to 4
    samples, its first code."""

    device = torch.device("cpu")

    def __init__(self, end=3.0, positions=120):
        super().__init__()
        self.config = SimpleNamespace(
            dim=WIDTH,
            num_codebooks=BOOKS,
            codebook_size=CODES,
            semantic_begin_id=FIRST_CODE,
            semantic_end_id=FIRST_CODE + CODES - 1,
            eos_token_id=END,
            max_seq_len=positions,
            ras_window_size=RECENT,
            ras_temperature=1.0,
            ras_top_p=0.9,
            norm_fastlayer_input=True,
            codec_sample_rate=44100,
        )
        torch.manual_seed(0)
        self.embeddings = torch.nn.Embedding(VOCABULARY, WIDTH)
        self.codebook_embeddings = torch.nn.Embedding(BOOKS * CODES, WIDTH)
        self.layers, self.norm = torch.nn.ModuleList([Block(), Block()]), torch.nn.LayerNorm(WIDTH)
        self.fast_project_in, self.fast_embeddings = (
            torch.nn.Linear(WIDTH, WIDTH),
            torch.nn.Embedding(CODES, WIDTH),
        )
        self.fast_layers, self.fast_norm = torch.nn.ModuleList([Block(), Block()]), torch.nn.LayerNorm(WIDTH)
        self.fast_output = torch.nn.Linear(WIDTH, CODES, bias=False)
        for parameter in self.parameters():
            torch.nn.init.normal_(parameter, std=0.6)
        # The logits are the state times the embeddings: the state's first number is 1, and
        # only the end's embedding has a first number.
        with torch.no_grad():
            self.norm.weight[0], self.norm.bias[0] = 0.0, 1.0
            self.embeddings.weight[:, 0] = 0.0
            self.embeddings.weight[END, 0] = end
        self.freqs_cis, self.fast_freqs_cis = turns(positions), turns(BOOKS)
        self.encoded = []

    def encode_audio(self, audio, lengths):
        self.encoded.append(int(lengths[0]))
        generator = torch.Generator().manual_seed(int(lengths[0]))
        # Padded, as a batch of recordings is.
        codes = torch.randint(0, CODES, (1, BOOKS, int(lengths[0]) // 10 + 2), generator=generator)
        return codes, lengths // 10

    def decode_audio(self, codes):
        waveforms = codes[:, 0].repeat_interleave(4, dim=1).to(torch.float64) / CODES
        return waveforms, torch.tensor([waveforms.shape[1]])

    def _prepare_prompt(self, text, reference_text=None, reference_codes=None):
        frames = [[ROLE, 0, 0, 0]]
        if reference_codes is not None:
            frames += [[ord(letter) % 20, 0, 0, 0] for letter in reference_text]
            frames += [[FIRST_CODE + int(codes[0]), *codes.tolist()] for codes in reference_codes.T]
        frames += [[ROLE, 0, 0, 0], *([ord(letter) % 20, 0, 0, 0] for letter in text), [ROLE, 0, 0, 0]]
        prompt = torch.tensor(frames).T[None]
        return prompt, torch.ones(1, prompt.shape[2], dtype=torch.long)

    def prompt(self, text, reference):
        """A take's prompt, made apart from the adapter's."""
        if reference is None:
            return self._prepare_prompt(text)[0][0]
        again, self.encoded = self.encoded, []
        codes, lengths = self.encode_audio(None, torch.tensor([len(reference) * 10]))
        self.encoded = again
        return self._prepare_prompt(text, "Original.", codes[0, :, : int(lengths[0])])[0][0]

    def alone(self, prompt, seed, frames=12, top_k=5, temperature=0.7, top_p=0.9):
        """The codes of one prompt by the rule of the model's `generate`, reading the whole
        sequence at every frame, or None at the cap."""
        noise = torch.rand(frames, BOOKS + 1, top_k, generator=torch.Generator().manual_seed(seed))
        prompt, recent, made = prompt.T, [], []
        for frame in range(frames):
            books = torch.arange(BOOKS) * CODES
            code = (prompt[:, :1] >= FIRST_CODE) & (prompt[:, :1] < FIRST_CODE + CODES)
            x = self.embeddings(prompt[:, 0]) + self.codebook_embeddings(prompt[:, 1:] + books).sum(1) * code
            for block in self.layers:
                x = block(x, self.freqs_cis[: len(x)])
            state = self.norm(x[-1])
            logits = self.embeddings.weight @ state
            logits[:END] = logits[END + 1 : FIRST_CODE] = logits[FIRST_CODE + CODES :] = -torch.inf
            token = sample(logits, noise[frame, 0], top_k, temperature, top_p)
            if token in recent[-RECENT:] and token != END:
                token = sample(logits, noise[frame, 1], top_k, 1.0, 0.9)
            if frame:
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
                        self.fast_output(self.fast_norm(x[-1])),
                        noise[frame, book + 1],
                        top_k,
                        temperature,
                        top_p,
                    )
                )
            made.append(codes)
            prompt = torch.cat([prompt, torch.tensor([[token, *codes]])])
        return None


def sample(logits, noise, top_k, temperature, top_p):
    """The model's draw among the `top_k` most likely with `noise`."""
    ordered, ids = torch.sort(logits, descending=True)
    left_out = (torch.softmax(ordered, dim=-1).cumsum(-1) > top_p) | (torch.arange(len(ids)) >= top_k)
    left_out[0] = False
    likely = torch.softmax(ordered.masked_fill(left_out, -torch.inf) / temperature, dim=-1)
    return int(ids[torch.argmax(likely[:top_k] / -torch.log(noise))])


class Processor:
    """A recording is ten samples for each letter of its path."""

    def _load_audio(self, path, rate):
        return torch.zeros(len(path) * 10)

    def __call__(self, text, reference_text=None, reference_codes=None):
        if reference_codes is None:
            return dict(text=text[0])
        if not reference_text[0]:
            raise ValueError("reference_text is required when a reference voice is provided")
        return dict(text=text[0], reference_text=reference_text[0], reference_codes=reference_codes[0])


def request(text, seed=43, reference="/ref.wav", transcript="Original."):
    voice = Voice(reference_audio=reference, reference_text=transcript)
    return SynthesisRequest(text, "pl", voice, seed, "test")


class Audio8FastTests(unittest.TestCase):
    def setUp(self):
        audio8_fast._steps.cache_clear()
        audio8_fast._reference_codes.cache_clear()
        gradients = torch.no_grad()
        gradients.__enter__()
        self.addCleanup(gradients.__exit__, None, None, None)

    def batch(self, model, requests, spec=SPEC):
        with patch.object(audio8_fast, "load_audio8_fast", return_value=(model, Processor())) as load:
            outputs = batch_audio8_fast(spec, requests)
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        return outputs

    def assert_as_alone(self, model, takes, outputs, frames=12):
        """Each take, (text, seed, reference), is the one generated alone; their lengths differ."""
        lengths = set()
        for (text, seed, reference), audio in zip(takes, outputs, strict=True):
            codes = model.alone(model.prompt(text, reference), seed, frames)
            lengths.add(None if codes is None else codes.shape[1])
            if codes is None:
                self.assertIsInstance(audio, GenerationLimitError)
            elif not codes.shape[1]:
                self.assertIs(type(audio), RuntimeError)
            else:
                self.assertEqual((audio.sample_rate, audio.samples.dtype), (44100, np.float32))
                np.testing.assert_allclose(audio.samples, model.decode_audio(codes[None])[0][0].numpy())
        return lengths

    def takes(self):
        takes = [
            ("One.", 43, "/a"),
            ("A longer text here.", 44, "/ref.wav"),
            ("Mid one.", 45, None),
            ("Then.", 46, "/a"),
        ]
        return takes + [(f"Text {at}.", 50 + at, "/ref.wav") for at in range(6)]

    def test_takes_of_different_lengths_are_generated_as_alone(self):
        model, takes = Model(), self.takes()
        outputs = self.batch(model, [request(text, seed, reference) for text, seed, reference in takes])
        lengths = self.assert_as_alone(model, takes, outputs)
        self.assertGreater(len(lengths - {None}), 2)
        # A recording is encoded once.
        self.assertEqual(sorted(model.encoded), [20, 80])

    def test_more_takes_than_rows_are_generated_in_groups(self):
        model, takes = Model(), self.takes()
        with (
            patch.object(audio8_fast, "ROWS", 4),
            patch.object(
                audio8_fast.Steps, "generate", autospec=True, side_effect=audio8_fast.Steps.generate
            ) as generate,
        ):
            outputs = self.batch(model, [request(text, seed, reference) for text, seed, reference in takes])
        self.assertEqual([len(call.args[1]) for call in generate.call_args_list], [4, 4, 2])
        self.assert_as_alone(model, takes, outputs)

    def test_a_take_that_does_not_end_fails_at_the_cap(self):
        capped, also = self.batch(Model(end=-1e9), [request("One."), request("Two.", 44)])
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIsInstance(also, GenerationLimitError)

    def test_a_long_prompt_runs_alone(self):
        prompts = [torch.zeros(BOOKS + 1, size) for size in [10] * 17 + [31] + [10] * 2]
        groups = list(audio8_fast._groups(range(20), prompts, 30))
        self.assertEqual([len(group) for group in groups], [16, 1, 3])
        self.assertEqual(groups[1], [17])
        # Its frames end where the model's positions do.
        model = Model(positions=40)
        long = "A text of thirty letters here."
        capped, short = self.batch(model, [request(long, reference=None), request("One.", reference=None)])
        self.assertIsNone(model.alone(model.prompt(long, None), 43, frames=40 - 33))
        self.assertIsInstance(capped, GenerationLimitError)
        self.assert_as_alone(model, [("One.", 43, None)], [short])
        (failed,) = self.batch(model, [request("x" * 40, reference=None)])
        self.assertIn("Prompt length 43 must be smaller than 40", str(failed))

    def test_a_take_that_fails_does_not_stop_the_others(self):
        model = Model()
        failed, good = self.batch(model, [request("One.", transcript=None), request("One.")])
        self.assertIn("reference_text is required", str(failed))
        self.assert_as_alone(model, [("One.", 43, "/ref.wav")], [good])

    def test_a_failure_of_the_device_is_raised(self):
        model = Model()
        model.decode_audio = lambda codes: 1 / 0
        failed, _ = self.batch(model, [request("Text 1.", 51), request("Text 2.", 52)])
        self.assertIsInstance(failed, ZeroDivisionError)

        def broken(audio, lengths):
            raise RuntimeError("CUDA error: device-side assert triggered")

        model.encode_audio = broken
        with self.assertRaisesRegex(RuntimeError, "CUDA error"):
            self.batch(model, [request("One.", reference="/other.wav")])

    def test_loader_runs_the_pinned_weights_and_the_checkpoint(self):
        hub, transformers, safetensors = MagicMock(), MagicMock(), MagicMock()
        hub.snapshot_download.return_value = "/snapshot"
        self.addCleanup(audio8_fast.load_audio8_fast.cache_clear)
        modules = {"huggingface_hub": hub, "transformers": transformers, "safetensors.torch": safetensors}
        with patch.dict(sys.modules, modules):
            model, processor = audio8_fast.load_audio8_fast("exact", "pinned", "/row.safetensors")
        self.assertEqual(
            (hub.snapshot_download.call_args.args, hub.snapshot_download.call_args.kwargs),
            (("exact",), {"revision": "pinned"}),
        )
        loaded = transformers.AutoModel.from_pretrained
        self.assertEqual(loaded.call_args.args, ("/snapshot",))
        self.assertIs(model, loaded.return_value.eval.return_value.to.return_value)
        self.assertIs(processor, transformers.AutoProcessor.from_pretrained.return_value)
        model.load_state_dict.assert_called_once_with(safetensors.load_file.return_value)
        safetensors.load_file.assert_called_once_with("/row.safetensors")

    def test_a_checkpoint_and_the_settings_reach_the_steps(self):
        spec = {**SPEC, "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.object(audio8_fast, "load_audio8_fast", return_value=(Model(), Processor())) as load,
            patch.object(audio8_fast, "checkpoint_file", return_value="/weights.safetensors") as fetch,
            patch.object(audio8_fast, "_steps") as steps,
        ):
            batch_audio8_fast(spec, [])
        self.assertEqual(fetch.call_args.args, (spec,))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/weights.safetensors"))
        settings = (("max_new_tokens", 12), ("temperature", 0.7), ("top_k", 5), ("top_p", 0.9))
        self.assertEqual(steps.call_args.args, ("exact", "pinned", "/weights.safetensors", settings))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(
                audio8_fast, "batch_audio8_fast", return_value=[GenerationLimitError("cap")]
            ) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_audio8_fast(SPEC, request("One."))
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_audio8_fast.batch, batch_audio8_fast)


if __name__ == "__main__":
    unittest.main()
