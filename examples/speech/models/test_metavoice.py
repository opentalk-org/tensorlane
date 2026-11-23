import hashlib
import io
import os
import sys
import tempfile
import unittest
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import patch

import numpy as np
import soundfile
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import metavoice
from examples.speech.models.metavoice import END_OF_AUDIO, batch_metavoice, synthesize_metavoice

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"top_p": 0.9}}
KEY = ("exact", "pinned", None)
DIM, HEADS, VOCAB, BLOCK = 16, 2, END_OF_AUDIO + 4, 24
SAMPLING = dict(top_p=0.95, guidance_scale=3.0, temperature=1.0)


class Attention(torch.nn.Module):
    dim, n_local_heads, head_dim = DIM, HEADS, DIM // HEADS

    def __init__(self):
        super().__init__()
        self.wqkv, self.wo = torch.nn.Linear(DIM, 3 * DIM, bias=False), torch.nn.Linear(DIM, DIM, bias=False)


class Block(torch.nn.Module):
    def __init__(self):
        super().__init__()
        self.attention, self.feed_forward = (
            Attention(),
            torch.nn.Sequential(torch.nn.Linear(DIM, DIM), torch.nn.Tanh()),
        )
        self.attention_norm, self.ffn_norm = torch.nn.LayerNorm(DIM), torch.nn.LayerNorm(DIM)

    def whole(self, x):
        """MetaVoice's block over a whole sequence, every position seeing those before it."""
        rows, count, _ = x.shape
        q, k, v = (
            part.view(rows, count, HEADS, -1).transpose(1, 2)
            for part in self.attention.wqkv(self.attention_norm(x)).chunk(3, dim=-1)
        )
        ahead = torch.full((count, count), -torch.inf).triu(1)
        weights = torch.softmax(q @ k.transpose(-1, -2) / (DIM // HEADS) ** 0.5 + ahead, dim=-1)
        h = x + self.attention.wo((weights @ v).transpose(1, 2).reshape(rows, count, DIM))
        return h + self.feed_forward(self.ffn_norm(h))


class First(torch.nn.Module):
    """MetaVoice's first stage with two small blocks. `end` is added to the logit of the
    token that ends the audio."""

    config = SimpleNamespace(block_size=BLOCK)

    def __init__(self, end):
        super().__init__()
        torch.manual_seed(0)
        self.tok_embeddings, self.pos_embeddings = (
            torch.nn.Embedding(VOCAB, DIM),
            torch.nn.Embedding(BLOCK, DIM),
        )
        self.speaker_cond_pos = torch.nn.Linear(4, DIM, bias=False)
        self.layers = torch.nn.ModuleList([Block(), Block()])
        self.norm, self.output = torch.nn.LayerNorm(DIM), torch.nn.Linear(DIM, VOCAB)
        with torch.no_grad():
            self.output.bias.zero_()
            self.output.bias[END_OF_AUDIO] = end

    def alone(self, prompt, speaker, seed, top_p, guidance_scale, temperature):
        """One take as `fast_inference_utils.generate` makes it, reading the whole sequence
        at every token and sampling by MetaVoice's functions."""
        generator = torch.Generator().manual_seed(seed)
        voice = torch.stack([self.speaker_cond_pos(speaker[0]), torch.zeros(DIM)])[:, None]
        tokens, written = prompt.clone(), []
        while len(tokens) < BLOCK:
            positions = torch.arange(len(tokens))
            x = self.tok_embeddings(tokens.repeat(2, 1)) + self.pos_embeddings(positions) + voice
            for layer in self.layers:
                x = layer.whole(x)
            conditioned, unconditioned = self.output(self.norm(x[:, -1]))
            logits = (guidance_scale * conditioned + (1 - guidance_scale) * unconditioned) / temperature
            ordered, order = torch.sort(logits, descending=False)
            remove = ordered.softmax(dim=-1).cumsum(dim=-1) <= (1 - top_p)
            remove[-1:] = 0
            likely = logits.masked_fill(remove.scatter(0, order, remove), -torch.inf).softmax(dim=-1)
            token = int(torch.argmax(likely / torch.empty(VOCAB).exponential_(generator=generator)))
            if token == END_OF_AUDIO:
                return written
            written.append(token)
            tokens = torch.cat([tokens, torch.tensor([token], dtype=torch.int)])
        return None


def prompts_of(*sizes):
    torch.manual_seed(1)
    return [torch.randint(END_OF_AUDIO + 1, VOCAB, (size,), dtype=torch.int) for size in sizes]


class FirstStageTests(unittest.TestCase):
    def setUp(self):
        gradients = torch.no_grad()
        gradients.__enter__()
        self.addCleanup(gradients.__exit__, None, None, None)

    def test_takes_of_different_lengths_are_generated_as_alone(self):
        model = First(end=6.0)
        prompts = prompts_of(3, 7, 5, 4, 7, 2)
        speakers = [torch.randn(1, 4) for _ in prompts]
        seeds = [43, 44, 45, 46, 47, 48]
        # A cache that grows three times, and a batch that is halved.
        with patch.object(metavoice, "WINDOW", 8), patch.object(metavoice, "CHECK", 2):
            together = metavoice._first_stage(model, prompts, speakers, seeds, **SAMPLING)
        alone = [
            model.alone(prompt, speaker, seed, **SAMPLING)
            for prompt, speaker, seed in zip(prompts, speakers, seeds, strict=True)
        ]
        self.assertEqual(together, alone)
        lengths = {None if take is None else len(take) for take in together}
        self.assertGreater(len(lengths), 3)
        # A take's tokens do not depend on the takes beside it.
        (first,) = metavoice._first_stage(model, prompts[:1], speakers[:1], seeds[:1], **SAMPLING)
        self.assertEqual(first, together[0])

    def test_a_take_that_fills_the_context_is_capped(self):
        model = First(end=-1e9)
        prompts = prompts_of(5, 20)
        speakers = [torch.randn(1, 4) for _ in prompts]
        self.assertEqual(metavoice._first_stage(model, prompts, speakers, [1, 2], **SAMPLING), [None, None])
        model = First(end=4.0)
        made = metavoice._first_stage(model, prompts, speakers, [1, 2], **SAMPLING)
        self.assertEqual(
            made, [model.alone(prompts[at], speakers[at], at + 1, **SAMPLING) for at in range(2)]
        )

    def test_each_take_draws_from_its_seed(self):
        model = First(end=6.0)
        prompts = prompts_of(4) * 3
        speakers = [torch.ones(1, 4)] * 3
        first, second, again = metavoice._first_stage(model, prompts, speakers, [43, 44, 43], **SAMPLING)
        self.assertIsNotNone(first)
        self.assertEqual(first, again)
        self.assertNotEqual(first, second)


class Second:
    """MetaVoice's second stage: a wav of as many samples as the take has codes, or None
    after a failure of the decoder."""

    def __init__(self, directory):
        self.directory, self.calls = directory, []
        self.decoder = SimpleNamespace(failure=None)

    def __call__(self, texts, encodec_tokens, speaker_embs, **settings):
        (text,), (codes,) = texts, encodec_tokens
        self.calls.append(
            dict(
                text=text,
                codes=codes.tolist(),
                speaker=speaker_embs.tolist(),
                draw=torch.rand(1).item(),
                **settings,
            )
        )
        if text == "Broken.":
            self.decoder.failure = ValueError("wav predicted is shorter than 400ms!")
            return [None]
        if text == "Lost.":
            self.decoder.failure = RuntimeError("CUDA error: device-side assert triggered")
            return [None]
        stem = os.path.join(self.directory, f"take{len(self.calls)}")
        soundfile.write(stem + ".wav", np.full(codes.shape[2], 0.5, dtype=np.float32), 24000)
        return [stem]


def model_in(directory):
    # Stands in for `deep-filter -D -o <directory> <file>`: the file, unchanged.
    program = Path(directory, "program")
    program.write_text('#!/bin/sh\nmkdir -p "$3" && cp "$4" "$3/"\n')
    program.chmod(0o755)
    return SimpleNamespace(
        first=SimpleNamespace(output=torch.nn.Linear(1, 1)),
        tokenizer=SimpleNamespace(encode=lambda text: [END_OF_AUDIO + 1] * len(text)),
        second=Second(directory),
        normalize_text=str.strip,
        # Codes under 1024 are the first codebook's, the others the second's.
        codebooks=lambda tokens: (
            [],
            [
                [t for t in tokens[0] if t < 1024],
                [t - 1024 for t in tokens[0] if 1024 <= t < END_OF_AUDIO],
            ],
        ),
        enhancer=str(program),
    )


def requests(*texts, reference="/ref.wav"):
    voice = Voice(reference_audio=reference, reference_text="Original.")
    return [SynthesisRequest(text, "en", voice, 43 + i, "test") for i, text in enumerate(texts)]


def speaker(model_id, revision, checkpoint, reference):
    if reference == "/short.wav":
        raise ValueError("MetaVoice needs a reference recording of at least 30 seconds")
    return torch.full((1, 2), float(len(reference)))


class MetaVoiceTests(unittest.TestCase):
    def batch(self, model, takes, first, spec=SPEC):
        with (
            patch.object(metavoice, "load_metavoice", return_value=model) as load,
            patch.object(metavoice, "_speaker", side_effect=speaker),
            patch.object(metavoice, "_first_stage", side_effect=first) as stage,
            patch.object(metavoice, "ROWS", 2),
        ):
            outputs = batch_metavoice(spec, takes)
        self.assertEqual(load.call_args.args, KEY)
        return outputs, stage

    def test_takes_run_in_groups_by_length_and_keep_their_failures(self):
        def first(model, prompts, speakers, seeds, **settings):
            # Per take as many pairs of codes as its prompt has tokens; the longest text fills the context.
            return [None if len(prompt) > 10 else [5, 1029] * len(prompt) for prompt in prompts]

        texts = ["Four", "Broken.", " A text that is long. ", "Si", "Bad voice"]
        takes = requests(*texts)
        takes[4] = requests("Bad voice", reference="/short.wav")[0]
        with tempfile.TemporaryDirectory() as directory:
            model = model_in(directory)
            (four, broken, capped, two, short), stage = self.batch(model, takes, first)
            self.assertEqual(os.listdir(directory), ["program"])
        self.assertEqual((four.sample_rate, four.samples.dtype, len(four.samples)), (48000, np.float32, 8))
        self.assertEqual(len(two.samples), 4)
        self.assertIsInstance(broken, ValueError)
        self.assertIn("shorter than 400ms", str(broken))
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIn("at least 30 seconds", str(short))
        # Groups of two, shortest first, each take with its seed and the first stage's settings.
        groups = [
            ([len(prompt) for prompt in call.args[1]], call.args[3], call.kwargs)
            for call in stage.call_args_list
        ]
        settings = dict(top_p=0.9, guidance_scale=3.0, temperature=1.0)
        self.assertEqual(groups, [([2, 4], [46, 43], settings), ([7, 20], [44, 45], settings)])
        self.assertEqual(stage.call_args_list[0].args[2][0].tolist(), [[8.0, 8.0]])
        # The second stage reads the take's two codebooks and draws from the take's seed.
        call = model.second.calls[1]
        self.assertEqual((call["text"], call["codes"]), ("Four", [[[5] * 4, [5] * 4]]))
        self.assertEqual(call["speaker"], [[[8.0, 8.0]]])
        self.assertEqual((call["batch_size"], call["top_k"], call["temperature"]), (1, 200, 1.0))
        self.assertEqual((call["guidance_scale"], call["top_p"], call["max_new_tokens"]), (None, None, None))
        expected = []
        for seed in (46, 43, 44):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call["draw"] for call in model.second.calls], expected)

    def test_a_failure_of_the_device_is_raised(self):
        with tempfile.TemporaryDirectory() as directory:
            with self.assertRaisesRegex(RuntimeError, "CUDA error"):
                self.batch(
                    model_in(directory), requests("Lost."), lambda model, prompts, *rest, **kw: [[5, 1029]]
                )

            def lost(*arguments, **settings):
                raise RuntimeError("CUDA out of memory")

            with self.assertRaisesRegex(RuntimeError, "CUDA out of memory"):
                self.batch(model_in(directory), requests("One."), lost)

    def test_a_group_that_fails_does_not_stop_the_others(self):
        def first(model, prompts, speakers, seeds, **settings):
            if len(prompts[0]) == 3:
                raise ValueError("no such token")
            return [[5, 1029] for _ in prompts]

        with tempfile.TemporaryDirectory() as directory:
            (bad, also, good), _ = self.batch(model_in(directory), requests("One", "Two", "Three"), first)
        self.assertIsInstance(bad, ValueError)
        self.assertIsInstance(also, ValueError)
        self.assertEqual(len(good.samples), 2)

    def test_an_unknown_setting_fails(self):
        def first(model, prompts, speakers, seeds, top_p, guidance_scale, temperature):
            return [[5, 1029] for _ in prompts]

        with tempfile.TemporaryDirectory() as directory:
            (failed,), _ = self.batch(
                model_in(directory), requests("One"), first, {**SPEC, "inference": {"speed": 2.0}}
            )
        self.assertIsInstance(failed, TypeError)

    def test_a_reference_is_embedded_once_and_must_last_30_seconds(self):
        librosa = ModuleType("librosa")
        librosa.get_duration = lambda path: 12.0 if path == "/short.wav" else 40.0
        embedded = []

        def embed(path, numpy):
            embedded.append((path, numpy))
            return torch.ones(3)

        model = SimpleNamespace(speakers=SimpleNamespace(embed_utterance_from_file=embed))
        metavoice._speaker.cache_clear()
        self.addCleanup(metavoice._speaker.cache_clear)
        with (
            patch.dict(sys.modules, {"librosa": librosa}),
            patch.object(metavoice, "load_metavoice", return_value=model),
        ):
            self.assertEqual(tuple(metavoice._speaker(*KEY, "/ref.wav").shape), (1, 3))
            metavoice._speaker(*KEY, "/ref.wav")
            with self.assertRaisesRegex(ValueError, "at least 30 seconds"):
                metavoice._speaker(*KEY, "/short.wav")
        self.assertEqual(embedded, [("/ref.wav", False)])

    def test_the_decoders_failure_is_kept(self):
        def decode(tokens, causal):
            if not tokens:
                raise ValueError("no tokens")
            return "stem"

        decoder = SimpleNamespace(decode=decode)
        metavoice._keep_failure(decoder)
        self.assertEqual(decoder.decode(tokens=[1], causal=False), "stem")
        with self.assertRaises(ValueError):
            decoder.decode(tokens=[], causal=False)
        self.assertIn("no tokens", str(decoder.failure))

    def test_the_enhancer_returns_the_take_at_48_khz_without_the_executables_padding(self):
        with tempfile.TemporaryDirectory() as directory:
            noisy, enhanced = Path(directory, "take.wav"), Path(directory, "enhanced")
            tone = 0.5 * np.sin(2 * np.pi * 440 * np.arange(24000) / 24000)
            soundfile.write(noisy, tone.astype(np.float32), 24000)
            made = metavoice._enhance(model_in(directory).enhancer, str(noisy), str(enhanced))
            self.assertEqual(made, str(enhanced))
            samples, rate = soundfile.read(enhanced, dtype="float32")
            self.assertEqual(soundfile.info(enhanced).subtype, "PCM_16")
        self.assertEqual((rate, samples.shape), (48000, (48000,)))
        expected = 0.5 * np.sin(2 * np.pi * 440 * np.arange(48000) / 48000)
        np.testing.assert_allclose(samples[100:-100], expected[100:-100], atol=2e-3)

    def test_audio_is_written_as_audiocraft_normalizes_it(self):
        utils = ModuleType("audiocraft.data.audio_utils")
        utils.normalize_audio = lambda wav, **settings: calls.append((tuple(wav.shape), settings)) or wav / 2
        calls = []
        modules = {name: ModuleType(name) for name in ("audiocraft", "audiocraft.data")}
        with (
            tempfile.TemporaryDirectory() as directory,
            patch.dict(sys.modules, {**modules, "audiocraft.data.audio_utils": utils}),
        ):
            stem = os.path.join(directory, "take")
            metavoice._write(
                stem, torch.full((4,), 0.5), 24000, strategy="loudness", loudness_compressor=True
            )
            samples, rate = soundfile.read(stem + ".wav", dtype="float32")
            self.assertEqual(soundfile.info(stem + ".wav").subtype, "PCM_16")
        self.assertEqual((rate, samples.tolist()), (24000, [0.25] * 4))
        self.assertEqual(
            calls,
            [
                (
                    (1, 4),
                    dict(sample_rate=24000, stem_name=stem, strategy="loudness", loudness_compressor=True),
                )
            ],
        )

    def test_the_enhancers_executable_is_checked_by_its_hash(self):
        hub = ModuleType("huggingface_hub")
        with tempfile.TemporaryDirectory() as directory:
            hub.constants = ModuleType("constants")
            hub.constants.HF_HOME = directory
            with (
                patch.dict(sys.modules, {"huggingface_hub": hub}),
                patch("urllib.request.urlopen", side_effect=lambda url: io.BytesIO(b"program")) as fetch,
            ):
                with self.assertRaisesRegex(ValueError, "differs from the pinned one"):
                    metavoice._enhancer()
                self.assertEqual(os.listdir(os.path.join(directory, "code")), [])
                with patch.object(metavoice, "ENHANCER_SHA256", hashlib.sha256(b"program").hexdigest()):
                    path = metavoice._enhancer()
                    self.assertEqual(metavoice._enhancer(), path)
                self.assertEqual(fetch.call_count, 2)
                self.assertEqual(Path(path).read_bytes(), b"program")
                self.assertTrue(os.access(path, os.X_OK))

    def test_a_checkpoint_reaches_the_loader(self):
        spec = {**SPEC, "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.object(metavoice, "load_metavoice") as load,
            patch.object(metavoice, "checkpoint_file", return_value="/first_stage.pt"),
        ):
            batch_metavoice(spec, [])
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/first_stage.pt"))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(metavoice, "batch_metavoice", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_metavoice(SPEC, requests("One.")[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_metavoice.batch, batch_metavoice)


if __name__ == "__main__":
    unittest.main()
