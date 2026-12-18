"""Small CPU checks for tensor packing, isolated sampling and scalar backend guards."""

from __future__ import annotations

import inspect
import unittest
from pathlib import Path

from ..models.common.runtime import RefCache
from ..models.speech.tts.cloning.step_editx import StepEditX
from ..models.speech.tts.codec.parler import _override_multinomial, _sampler
from ..models.speech.tts.external.phonon_31m import Phonon31M
from ..models.speech.tts.external.ribt import Ribt
from ..models.speech.tts.external.scyllasband import ScyllasBand
from ..models.speech.tts.external.voxtral import Voxtral
from ..models.speech.tts.external.woof import Woof
from ..models.speech.tts.external.zonos3_mini import Zonos3Mini
from ..models.speech.tts.flow.sopro_semantic import _sample_semantic_batch
from ..models.speech.tts.multimodal.qwen_generation import _sample_logits_per_row
from ..models.speech.tts.provider_batches import by_shape, complete


class ProviderGuards(unittest.TestCase):
    def test_singleton_only_backends_reject_batches_before_loading(self):
        data = {
            "text": "test",
            "language": "en",
            "voice_id": None,
            "seed": 3,
            "reference_audio": b"ref",
            "reference_text": "hello",
        }
        for cls in (Phonon31M, Ribt, ScyllasBand, StepEditX, Voxtral, Woof, Zonos3Mini):
            with self.subTest(provider=cls.__name__):
                op = cls(Path("."))
                rows = {name: [data[name]] * 2 for name in inspect.signature(op).parameters}
                with self.assertRaises(NotImplementedError):
                    op(**rows)

    def test_missing_outputs_cannot_shift_rows(self):
        with self.assertRaisesRegex(RuntimeError, "row 1"):
            complete([b"a", None, b"c"])
        with self.assertRaises(ValueError):
            by_shape([1, 2], lambda _: (), lambda group: group[:1])


class TensorBatches(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        try:
            import torch
        except ModuleNotFoundError:
            raise unittest.SkipTest("CPU tensor tests require torch") from None
        cls.torch = torch

    def test_shape_buckets_run_one_convolution_per_group_after_deduplication(self):
        torch = self.torch
        cache = RefCache(max_entries=2)
        calls = []
        weight = torch.tensor([[[1.0, -2.0, 1.0]]])

        def convolve(group):
            batch = torch.stack(group).unsqueeze(1)
            calls.append(tuple(batch.shape))
            return torch.nn.functional.conv1d(batch, weight).flatten(1).unbind()

        def misses(clips):
            return by_shape(
                [torch.tensor(list(x), dtype=torch.float32) for x in clips],
                lambda x: x.shape,
                convolve,
            )

        clips = [b"abe", b"zzab", b"abc", b"abe", b"ttta"]
        rows = cache.get_many(clips, misses)
        self.assertEqual(calls, [(2, 1, 3), (2, 1, 4)])
        self.assertEqual([x.tolist() for x in rows], [[2], [-25, 26], [0], [2], [0, -19]])

    def test_parler_sampling_is_thread_local_and_uses_per_row_seeds(self):
        torch = self.torch
        original = torch.multinomial
        probabilities = torch.full((4, 17), 1 / 17)

        def sample(seeds):
            with _override_multinomial(_sampler(seeds, 2, 3, "cpu")):
                self.assertIs(torch.multinomial, original)
                return torch.cat(
                    [torch.multinomial(probabilities[: 2 * len(seeds)], 1) for _ in range(3)],
                    dim=1,
                )

        self.assertTrue(torch.equal(sample([3, 5]), torch.cat([sample([3]), sample([5])])))
        self.assertIs(torch.multinomial, original)

    def test_sopro_qwen_sampling_independent_of_other_requests(self):
        torch = self.torch
        logits = torch.linspace(-1, 2, 24).view(3, 8)
        seeds = [11, 21, 31]

        def sample(rows):
            generators = [torch.Generator().manual_seed(seeds[i]) for i in rows]
            semantic = _sample_semantic_batch(logits[rows], generators, 0.8, 0.9, 6, 6, 7, False)
            predicted = _sample_logits_per_row(logits[rows], True, 0.6, 5, 0.8, generators)
            return torch.stack([semantic, predicted], dim=1)

        baseline = torch.cat([sample([i]) for i in [2, 0, 1]])
        self.assertTrue(torch.equal(sample([2, 0, 1]), baseline))
        self.assertTrue((baseline[:, 0] < 6).all())
