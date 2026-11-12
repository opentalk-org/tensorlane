import sys
import tempfile
import types
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import kittentts2
from examples.speech.models.kittentts2 import Steps, batch_kittentts2, synthesize_kittentts2

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"preset": "expressive"}}
PRESETS = {
    "stable": dict(temperature=0.8, top_k=50, top_p=0.8),
    "expressive": dict(temperature=0.9, top_k=50, top_p=0.9, min_p=0.0),
}
ADVANCED = dict(
    repetition_penalty=1.1, repetition_window=50, token_run_penalty=1.3, token_run_grace=10, chunk_gap_s=0.16
)
PENALTIES = dict(repetition_penalty=1.1, repetition_window=50, token_run_penalty=1.3, token_run_grace=10)
TOKENS = SimpleNamespace(audio_id_base=20, audio_id_end=80, speech_end_id=7, stop_id=8)
# The package's prompt of a chunk, as what it is built from.
PACKAGE = {
    "kittenml.kittentts2.prompt": SimpleNamespace(
        build_generation_prompt=lambda token_map, ids, reference_prefix, emotion_ids: (
            token_map,
            reference_prefix,
            "".join(map(chr, ids)),
            emotion_ids,
        )
    )
}


class Model:
    """The package's model: a text is its chunks between bars, a chunk's audio its tokens, a
    speaker the name of its voice or its recording."""

    sample_rate = 24000
    device = "cpu"
    token_map = TOKENS
    model = "llm"
    tokenizer = SimpleNamespace(encode=lambda chunk, add_special_tokens: [ord(c) for c in chunk])

    def __init__(self):
        self.calls, self.decoded, self.gaps = [], [], []
        self.codec = SimpleNamespace(decode=self.decode)

    def _generate_tokens(self, *chunk):
        raise AssertionError("one chunk at a time")

    def generate_stream(
        self, text, preset, max_new_tokens, normalize, voice=None, reference=None, reference_text=None
    ):
        self.calls.append(
            dict(text=text, preset=preset, normalize=normalize, voice=voice, reference=reference)
        )
        if text == "bad":
            raise KeyError("no such word")
        speaker = {
            "prefix": reference_text,
            "embedding": voice or reference,
            "conditioning": f"as {reference}",
        }
        chunks = text.split("|")
        for chunk in chunks:
            budget = max_new_tokens if len(chunks) == 1 else 200
            tokens = self._generate_tokens(
                speaker, chunk, PRESETS[preset], budget, chunk != "alone", None, ADVANCED
            )
            if tokens:
                yield np.asarray(tokens, dtype=np.float32)

    def decode(self, conditioning, tokens):
        self.decoded.append((conditioning, tokens))
        return np.asarray(tokens, dtype=np.float32) if tokens else None

    def _join(self, chunks, gap):
        chunks = [chunk for chunk in chunks if chunk is not None]
        if not chunks:
            raise RuntimeError("the model produced no audio tokens")
        self.gaps.append(gap)
        return np.concatenate(chunks)


def requests(texts, language="pl", **voice):
    return [SynthesisRequest(text, language, Voice(**voice), 43 + i, "test") for i, text in enumerate(texts)]


class KittenTTS2Tests(unittest.TestCase):
    def run_batch(self, model, takes, generate, spec=SPEC):
        with (
            patch.dict(sys.modules, PACKAGE),
            patch.object(kittentts2, "load_kittentts2", return_value=model) as load,
            patch.object(kittentts2, "_generate", side_effect=generate),
        ):
            return batch_kittentts2(spec, takes), load

    def test_chunks_of_all_takes_generate_together_each_take_from_its_seed(self):
        model, calls = Model(), []

        def generate(llm, token_map, prompts, speakers, budgets, uniform, **sampling):
            calls.append((llm, token_map, prompts, speakers, budgets, uniform, sampling))
            # A chunk's tokens: its length and its last character; none for "-", capped at "!".
            return [
                None if chunk[-1] == "!" else [] if chunk == "-" else [len(chunk), ord(chunk[-1])]
                for _, _, chunk, _ in prompts
            ]

        texts = ["a|bcd|ef", "-", "g", "long|!", "bad", "alone"]
        takes = requests(texts, reference_audio="/ref.wav", reference_text="Original.")
        (first, empty, one, capped, failed, last), load = self.run_batch(model, takes, generate)
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        ((llm, token_map, prompts, speakers, budgets, uniform, sampling),) = calls
        self.assertEqual((llm, token_map), ("llm", TOKENS))
        self.assertEqual(sampling, {**PRESETS["expressive"], **PENALTIES})
        # Longest chunk first; the reference is in the prompt unless the package leaves it out.
        self.assertEqual(
            prompts,
            [(TOKENS, None, "alone", None)]
            + [(TOKENS, "Original.", chunk, None) for chunk in ("long", "bcd", "ef", "a", "-", "g", "!")],
        )
        self.assertEqual(speakers, ["/ref.wav"] * 8)
        self.assertEqual(budgets, [1000, 200, 200, 200, 200, 1000, 1000, 200])
        expected = {
            seed: torch.rand(
                (chunks, 1000), dtype=torch.float64, generator=torch.Generator().manual_seed(seed)
            )
            for seed, chunks in ((43, 3), (44, 1), (45, 1), (46, 2), (48, 1))
        }
        drawn = [(48, 0), (46, 0), (43, 1), (43, 2), (43, 0), (44, 0), (45, 0), (46, 1)]
        for row, (seed, chunk) in enumerate(drawn):
            self.assertTrue(torch.equal(uniform[row], expected[seed][chunk]), row)
        # A take's chunks are decoded as its recording and joined in the order of its text.
        self.assertEqual(
            model.decoded[:3],
            [("as /ref.wav", [1, ord("a")]), ("as /ref.wav", [3, ord("d")]), ("as /ref.wav", [2, ord("f")])],
        )
        self.assertEqual(model.gaps, [0.16] * 3)
        self.assertEqual(first.samples.tolist(), [1, ord("a"), 3, ord("d"), 2, ord("f")])
        self.assertEqual((first.sample_rate, first.samples.dtype), (24000, np.float32))
        self.assertIn("no audio tokens", str(empty))
        self.assertEqual(one.samples.tolist(), [1, ord("g")])
        self.assertIs(type(capped), GenerationLimitError)
        self.assertIsInstance(failed, KeyError)
        self.assertEqual(last.samples.tolist(), [5, ord("e")])
        self.assertNotIn("_generate_tokens", vars(model))
        self.assertEqual(
            model.calls[0],
            dict(text="a|bcd|ef", preset="expressive", normalize=False, voice=None, reference="/ref.wav"),
        )

    def test_more_chunks_than_rows_run_in_groups_and_a_failed_group_fails_its_takes(self):
        sizes = []

        def generate(llm, token_map, prompts, speakers, budgets, uniform, **sampling):
            sizes.append((len(prompts), tuple(uniform.shape)))
            if len(sizes) == 2:
                raise ValueError("this group")
            return [[1]] * len(prompts)

        with patch.object(kittentts2, "ROWS", 2):
            (short, long), _ = self.run_batch(Model(), requests(["a", "bb|ccc"]), generate)
        self.assertEqual(sizes, [(2, (2, 1000)), (1, (1, 1000))])
        # The group that is not full holds the shortest chunks.
        self.assertIsInstance(short, ValueError)
        self.assertEqual(long.samples.tolist(), [1, 1])

    def test_a_failure_of_the_device_is_raised(self):
        def generate(llm, token_map, prompts, speakers, budgets, uniform, **sampling):
            raise RuntimeError("CUDA error: device-side assert triggered")

        model = Model()
        with self.assertRaisesRegex(RuntimeError, "CUDA error"):
            self.run_batch(model, requests(["a"]), generate)
        self.assertNotIn("_generate_tokens", vars(model))

    def test_a_voice_without_a_recording_is_a_built_in_voice_of_its_language(self):
        model = Model()
        takes = requests(["a"]) + requests(["b"], "en") + requests(["c"], "en", parameters={"voice": "Kiki"})
        self.run_batch(
            model,
            takes,
            lambda llm, token_map, prompts, *rest, **sampling: [[1]] * len(prompts),
            {"model_id": "exact", "revision": "pinned"},
        )
        self.assertEqual([call["voice"] for call in model.calls], ["PolishNewsAnchor", "Bruno", "Kiki"])
        self.assertEqual([call["normalize"] for call in model.calls], [False, True, True])
        self.assertEqual(model.calls[0]["preset"], "stable")
        self.assertIsNone(model.calls[0]["reference"])

    def test_checkpoint_row_reaches_the_loader(self):
        spec = {**SPEC, "checkpoint": {"project": "tts", "id": "step-1"}}
        with patch.object(kittentts2, "checkpoint_file", return_value="/step-1.safetensors") as fetch:
            _, load = self.run_batch(Model(), requests(["a"]), lambda *rows, **sampling: [[1]], spec)
        self.assertEqual(fetch.call_args.args, (spec,))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/step-1.safetensors"))

    def load(self, published, checkpoint):
        """What `KittenTTS` is called with, under fakes of the libraries the loader imports."""
        calls, self.spoken = [], []
        self.text = types.SimpleNamespace(
            normalize_text=lambda text, normalize: self.spoken.append((text, normalize)) or text.lower()
        )
        modules = {
            "huggingface_hub": types.SimpleNamespace(
                snapshot_download=lambda *args, **options: str(published)
            ),
            "kittenml": types.SimpleNamespace(
                KittenTTS=lambda path, **options: calls.append((path, options))
            ),
            "kittenml.kittentts2": types.SimpleNamespace(text=self.text),
        }
        with patch.dict(sys.modules, modules):
            kittentts2.load_kittentts2.__wrapped__("exact", "pinned", checkpoint)
        return calls[0]

    def test_the_language_model_runs_in_the_packages_torch_engine(self):
        self.assertEqual(self.load("/published", None), ("/published", {}))

    def test_a_text_is_rewritten_into_its_spoken_form_once(self):
        self.load("/published", None)
        spoken = [self.text.normalize_text(text, normalize=True) for text in ("One.", "Two.", "One.")]
        self.assertEqual(spoken, ["one.", "two.", "one."])
        self.assertEqual(self.spoken, [("One.", True), ("Two.", True)])

    def test_a_checkpoint_replaces_the_weights_file_of_the_published_directory(self):
        with tempfile.TemporaryDirectory() as root:
            published = Path(root, "published")
            (published / "lm").mkdir(parents=True)
            for name in ("config.json", "lm/tokenizer.json", kittentts2.WEIGHTS):
                (published / name).write_text(f"published {name}")
            checkpoint = Path(root, "step-1.safetensors")
            checkpoint.write_text("trained")
            path = Path(self.load(published, str(checkpoint))[0])
            self.assertNotEqual(path, published)
            self.assertEqual((path / kittentts2.WEIGHTS).read_text(), "trained")
            self.assertEqual((path / "lm/tokenizer.json").read_text(), "published lm/tokenizer.json")
            self.assertEqual((path / "config.json").read_text(), "published config.json")
            self.assertEqual((published / kittentts2.WEIGHTS).read_text(), f"published {kittentts2.WEIGHTS}")

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(kittentts2, "batch_kittentts2", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_kittentts2(SPEC, requests(["a"])[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_kittentts2.batch, batch_kittentts2)


class StepsTests(unittest.TestCase):
    """The step against a small Qwen3 with random weights and a speaker head."""

    @classmethod
    def setUpClass(cls):
        from transformers import Qwen3Config, Qwen3ForCausalLM

        torch.manual_seed(0)
        config = Qwen3Config(
            vocab_size=90,
            hidden_size=32,
            intermediate_size=64,
            num_hidden_layers=2,
            num_attention_heads=4,
            num_key_value_heads=2,
            head_dim=8,
        )
        cls.llm = Qwen3ForCausalLM(config).eval()
        cls.llm.spk_proj = torch.nn.Sequential(torch.nn.Linear(4, 32), torch.nn.LayerNorm(32))
        cls.prompts = [[3, 9, 4, 11, 5], [8, 2], [6, 12, 13]]
        cls.speakers = [torch.randn(1, 4) for _ in cls.prompts]

    def scores(self, row, ids):
        """The model's scores for the token after `ids`, the row's speaker in place of the first."""
        embedded = self.llm.model.embed_tokens(torch.tensor([ids]))
        embedded[0, 0] = self.llm.spk_proj(self.speakers[row])[0]
        return self.llm(inputs_embeds=embedded).logits[:, -1].clone()

    def follows(self, row, count):
        """The likeliest `count` tokens after the row's prompt."""
        ids = list(self.prompts[row])
        for _ in range(count):
            ids.append(int(self.scores(row, ids).argmax()))
        return ids[len(self.prompts[row]) :]

    def test_the_rows_of_a_batch_follow_the_model_each_from_its_own_prompt_and_speaker(self):
        greedy = dict(
            temperature=1.0, top_k=1, top_p=1.0, min_p=0.0, **{**PENALTIES, "repetition_penalty": 1.0}
        )
        greedy["token_run_penalty"] = 0.0
        with torch.inference_mode(), patch.object(kittentts2, "WINDOW", 8):
            steps = Steps(self.llm, TOKENS, self.prompts, self.speakers, torch.zeros(3, 40), **greedy)
            for _ in range(20):
                steps.step()
            for row in range(3):
                made = self.follows(row, 20)
                self.assertEqual(steps.tokens[row, :20].tolist(), made, row)
                self.assertEqual(bool(steps.ended[row]), 7 in made or 8 in made)

    def test_a_row_ends_at_an_end_token_or_fails_at_its_budget(self):
        greedy = dict(
            temperature=1.0, top_k=1, top_p=1.0, min_p=0.0, **{**PENALTIES, "repetition_penalty": 1.0}
        )
        greedy["token_run_penalty"] = 0.0
        budgets = [30, 4, 30]
        with torch.inference_mode():
            follows = [self.follows(row, 40) for row in range(3)]
        # Two tokens that end a row, the first of them only after the second row's budget.
        ends = follows[0][5], next(token for token in follows[1][4:] if token not in follows[0][:5])
        tokens = SimpleNamespace(audio_id_base=20, audio_id_end=80, speech_end_id=ends[0], stop_id=ends[1])
        expected = []
        for made, budget in zip(follows, budgets, strict=True):
            end = next((step for step, token in enumerate(made[:budget]) if token in ends), None)
            expected.append(None if end is None else [token - 20 for token in made[:end] if 20 <= token < 80])
        # The first row ends, and a token before its end is no codec token; the second is cut short.
        self.assertEqual((len(expected[0]), expected[1]), (4, None))
        for drop in (1, 8):
            with (
                torch.inference_mode(),
                patch.object(kittentts2, "DROP", drop),
                patch.object(kittentts2, "CHECK", 4),
            ):
                made = kittentts2._generate(
                    self.llm, tokens, self.prompts, self.speakers, budgets, torch.zeros(3, 30), **greedy
                )
            self.assertEqual(made, expected)

    def test_a_row_samples_as_the_package_does_and_the_same_alone_or_in_a_batch(self):
        from transformers import (
            LogitsProcessorList,
            TemperatureLogitsWarper,
            TopKLogitsWarper,
            TopPLogitsWarper,
        )

        uniform = torch.rand((3, 60), dtype=torch.float64, generator=torch.Generator().manual_seed(1))
        warpers = LogitsProcessorList(
            [TemperatureLogitsWarper(1.5), TopKLogitsWarper(6), TopPLogitsWarper(0.9)]
        )
        held = 0
        for window in (5, None):
            sampling = dict(
                temperature=1.5,
                top_k=6,
                top_p=0.9,
                min_p=0.0,
                repetition_penalty=0.6,
                repetition_window=window,
                token_run_penalty=0.7,
                token_run_grace=2,
            )
            with torch.inference_mode():
                together = Steps(self.llm, TOKENS, self.prompts, self.speakers, uniform, **sampling)
                alone = Steps(
                    self.llm, TOKENS, self.prompts[1:2], self.speakers[1:2], uniform[1:2], **sampling
                )
                for _ in range(40):
                    together.step()
                    alone.step()
                together.keep([False, True, False])
                for _ in range(20):
                    together.step()
                    alone.step()
                self.assertEqual(together.tokens[0, :60].tolist(), alone.tokens[0, :60].tolist())
                # The token drawn is where the row's draw falls in the distribution the package
                # samples from: `generate`'s scores after its two penalties and the warpers.
                prompt = self.prompts[1]
                ids = list(prompt)
                for step, token in enumerate(alone.tokens[0, :60].tolist()):
                    scores = self.scores(1, ids)
                    run = next(back for back in range(1, len(ids) + 1) if ids[-back:] != ids[-1:] * back) - 1
                    if 20 <= ids[-1] < 80 and run >= 2:
                        scores[0, ids[-1]] -= (run - 2 + 1) * 0.7
                        held += 1
                    history = ids[max(len(prompt), len(ids) - window) :] if window else ids
                    for seen in set(history) - {7, 8}:
                        scores[0, seen] = (
                            scores[0, seen] * 0.6 if scores[0, seen] < 0 else scores[0, seen] / 0.6
                        )
                    probabilities = warpers(torch.tensor([ids]), scores)[0].softmax(-1).double()
                    order = probabilities.argsort(descending=True)
                    below = probabilities[order].cumsum(-1)
                    at = order.tolist().index(token)
                    self.assertGreater(float(probabilities[token]), 0)
                    self.assertGreater(float(below[at]) + 1e-6, float(uniform[1, step]))
                    self.assertLess(float(below[at] - probabilities[token]) - 1e-6, float(uniform[1, step]))
                    ids.append(token)
        self.assertGreater(held, 0)


if __name__ == "__main__":
    unittest.main()
