import sys
import unittest
from types import ModuleType, SimpleNamespace
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import coqui
from examples.speech.models.coqui import batch_coqui, synthesize_coqui

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"top_k": 1}}
WIDTH, HEADS, CODES, START, STOP, LIMIT = 8, 2, 12, 10, 11, 14


class Block(torch.nn.Module):
    def __init__(self):
        super().__init__()
        self.ln_1, self.ln_2 = torch.nn.LayerNorm(WIDTH), torch.nn.LayerNorm(WIDTH)
        self.attn = torch.nn.Module()
        self.attn.c_attn, self.attn.c_proj = torch.nn.Linear(WIDTH, 3 * WIDTH), torch.nn.Linear(WIDTH, WIDTH)
        self.mlp = torch.nn.Sequential(torch.nn.Linear(WIDTH, WIDTH), torch.nn.GELU())


class Gpt(torch.nn.Module):
    """XTTS's GPT with two small blocks. `stop` is added to the stop code's logit."""

    heads, num_audio_tokens, max_gen_mel_tokens = HEADS, CODES, LIMIT
    start_text_token, stop_text_token, start_audio_token, stop_audio_token = 5, 0, START, STOP

    def __init__(self, stop):
        super().__init__()
        torch.manual_seed(0)
        self.gpt = torch.nn.Module()
        self.gpt.h, self.gpt.ln_f = torch.nn.ModuleList([Block(), Block()]), torch.nn.LayerNorm(WIDTH)
        self.final_norm, self.mel_head = torch.nn.LayerNorm(WIDTH), torch.nn.Linear(WIDTH, CODES)
        self.text_embedding, self.mel_embedding = (
            torch.nn.Embedding(6, WIDTH),
            torch.nn.Embedding(CODES, WIDTH),
        )
        self.text_pos_embedding, self.mel_pos_embedding = torch.nn.Module(), torch.nn.Module()
        self.text_pos_embedding.emb = torch.nn.Embedding(9, WIDTH)
        self.mel_pos_embedding.emb = torch.nn.Embedding(LIMIT + 1, WIDTH)
        for parameter in self.parameters():
            torch.nn.init.normal_(parameter)
        with torch.no_grad():
            self.mel_head.bias[STOP] = stop

    def states(self, prefix, codes):
        """The state before each of `codes` and after the last, the whole sequence read at once."""
        x = torch.cat(
            [prefix, self.mel_embedding(codes) + self.mel_pos_embedding.emb.weight[1 : len(codes) + 1]]
        )
        ahead = torch.full((len(x), len(x)), -torch.inf).triu(1)
        for block in self.gpt.h:
            query, key, value = (
                part.view(len(x), HEADS, -1).transpose(0, 1)
                for part in block.attn.c_attn(block.ln_1(x)).chunk(3, dim=-1)
            )
            weights = torch.softmax(query @ key.transpose(1, 2) / (WIDTH // HEADS) ** 0.5 + ahead, dim=-1)
            x = x + block.attn.c_proj((weights @ value).transpose(0, 1).reshape(len(x), WIDTH))
            x = x + block.mlp(block.ln_2(x))
        return self.final_norm(self.gpt.ln_f(x))[len(prefix) - 1 :]


class Model:
    """A text is its tokens, `|` between its sentences; "9" cannot be tokenized. The vocoder
    returns the latents' first two columns, plus the speaker's embedding."""

    config = SimpleNamespace(
        audio=SimpleNamespace(output_sample_rate=2000),
        gpt_cond_len=30,
        gpt_cond_chunk_len=4,
        max_ref_len=10,
        sound_norm_refs=False,
    )
    args = SimpleNamespace(gpt_max_text_tokens=6)

    def __init__(self, stop=4.0):
        self.cloned, self.gpt = [], Gpt(stop)
        self.tokenizer = SimpleNamespace(
            char_limits={"pl": 224}, encode=lambda text, lang: [int(token) % 6 for token in text]
        )
        self.hifigan_decoder = lambda latents, g: latents[:, :, :2] + g

    def clone_voice(self, reference, **settings):
        self.cloned.append((reference, settings))
        torch.manual_seed(len(reference))
        return {
            "gpt_conditioning_latents": torch.randn(1, 3, WIDTH),
            "speaker_embedding": torch.tensor(float(len(reference))),
        }

    def greedy(self, text, reference, penalty=5.0):
        """The audio of one sentence by XTTS's rule, reading the whole sequence at every code."""
        tokens = torch.tensor([5, *self.tokenizer.encode(text, "pl"), 0])
        gpt = self.gpt
        prefix = torch.cat(
            [
                self.clone_voice(reference)["gpt_conditioning_latents"][0],
                gpt.text_embedding(tokens) + gpt.text_pos_embedding.emb.weight[: len(tokens)],
                gpt.mel_embedding(torch.tensor([START])) + gpt.mel_pos_embedding.emb.weight[:1],
            ]
        )
        codes = torch.zeros(0, dtype=torch.long)
        while not len(codes) or codes[-1] != STOP:
            logits = gpt.mel_head(gpt.states(prefix, codes)[-1])
            seen = [1, START, *codes.tolist()]
            logits[seen] = torch.where(logits[seen] < 0, logits[seen] * penalty, logits[seen] / penalty)
            codes = torch.cat([codes, logits.argmax()[None]])
        return gpt.states(prefix, codes[:-1])[:, :2].flatten() + len(reference)


def split_module():
    module = ModuleType("TTS.tts.layers.xtts.tokenizer")
    module.split_sentence = lambda text, language, limit: text.split("|")
    return module


def request(text, seed=43, reference="/ref.wav"):
    return SynthesisRequest(
        text, "pl", Voice(reference_audio=reference, reference_text="Original."), seed, "test"
    )


class CoquiTests(unittest.TestCase):
    def setUp(self):
        coqui._voice.cache_clear()
        modules = patch.dict(sys.modules, {"TTS.tts.layers.xtts.tokenizer": split_module()})
        modules.start()
        self.addCleanup(modules.stop)
        gradients = torch.no_grad()
        gradients.__enter__()
        self.addCleanup(gradients.__exit__, None, None, None)

    def batch(self, model, requests, spec=SPEC):
        with patch.object(coqui, "load_coqui", return_value=model) as load:
            outputs = batch_coqui(spec, requests)
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        return outputs

    def test_sentences_of_different_lengths_are_generated_as_alone(self):
        model = Model()
        texts = ["1", "2345", "31|4", "22", "5143"]
        outputs = self.batch(
            model, [request(text, reference="/ref.wav" if at % 2 else "/b") for at, text in enumerate(texts)]
        )
        model.cloned.clear()
        for at, (text, audio) in enumerate(zip(texts, outputs, strict=True)):
            reference = "/ref.wav" if at % 2 else "/b"
            expected = torch.cat([model.greedy(sentence, reference) for sentence in text.split("|")])
            self.assertEqual((audio.sample_rate, audio.samples.dtype), (2000, np.float32))
            np.testing.assert_allclose(audio.samples, expected.numpy(), atol=1e-4)

    def test_a_reference_is_conditioned_once_with_the_models_settings(self):
        model = Model()
        self.batch(model, [request("12"), request("34"), request("5")])
        self.assertEqual(
            model.cloned,
            [
                (
                    "/ref.wav",
                    dict(gpt_cond_len=30, gpt_cond_chunk_len=4, max_ref_length=10, sound_norm_refs=False),
                )
            ],
        )

    def test_each_take_draws_from_its_seed(self):
        model = Model(stop=3.0)
        spec = {**SPEC, "inference": {"temperature": 3.0, "top_k": 6}}
        requests = [request("12", seed) for seed in (43, 44, 43, 45, 46)]
        first, second, again, *_ = outputs = self.batch(model, requests, spec)
        np.testing.assert_allclose(first.samples, again.samples, atol=1e-4)
        self.assertGreater(len({audio.samples.tobytes() for audio in outputs}), 2)
        # A take's audio does not depend on the takes beside it.
        (alone,) = self.batch(model, [request("12", 44)], spec)
        (beside,) = self.batch(model, [request("12", 44), request("3451", 7)], spec)[:1]
        np.testing.assert_allclose(alone.samples, beside.samples, atol=1e-4)
        np.testing.assert_allclose(alone.samples, second.samples, atol=1e-4)

    def test_a_sentence_at_the_cap_fails_its_take(self):
        model = Model(stop=-1e9)
        capped, split = self.batch(model, [request("12"), request("1|2")])
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIsInstance(split, GenerationLimitError)

    def test_a_take_that_fails_does_not_stop_the_others(self):
        model = Model()
        bad, long, good = self.batch(model, [request("1|x"), request("123451"), request("1")])
        self.assertIsInstance(bad, ValueError)
        self.assertIn("at most 6 tokens", str(long))
        np.testing.assert_allclose(good.samples, model.greedy("1", "/ref.wav").numpy(), atol=1e-4)

    def test_a_failure_of_the_device_is_raised(self):
        model = Model()
        model.hifigan_decoder = lambda latents, g: 1 / 0
        (failed,) = self.batch(model, [request("1")])
        self.assertIsInstance(failed, ZeroDivisionError)

        def broken(latents, g):
            raise RuntimeError("CUDA error: device-side assert triggered")

        model.hifigan_decoder = broken
        with self.assertRaisesRegex(RuntimeError, "CUDA error"):
            self.batch(model, [request("1")])

    def test_an_unknown_setting_fails(self):
        (failed,) = self.batch(Model(), [request("1")], {**SPEC, "inference": {"speed": 2.0}})
        self.assertIsInstance(failed, TypeError)

    def test_a_checkpoint_reaches_the_loader(self):
        with (
            patch.object(coqui, "load_coqui", return_value=Model()) as load,
            patch.object(coqui, "checkpoint_file", return_value="/weights") as fetch,
        ):
            batch_coqui(SPEC, [])
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/weights"))
        fetch.assert_called_once_with(SPEC)

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(coqui, "batch_coqui", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_coqui(SPEC, request("1"))
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_coqui.batch, batch_coqui)


if __name__ == "__main__":
    unittest.main()
