"""Provider-level CPU regressions for ragged prompts, output limits and voice conversion."""

import inspect
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from ..models.audio.wav import decode_wav_bytes
from ..models.common.runtime import GenerationLimitError
from ..models.speech.tts.acoustic.melotts import MeloTTS
from ..models.speech.tts.acoustic.vibevoice_15b import (
    _check_finished,
    _generation_batches,
    _reference_encoder,
)
from ..models.speech.tts.cloning.indextts25 import IndexTTS25
from ..models.speech.tts.cloning.openvoice import OpenVoice
from ..models.speech.tts.codec import soprano
from ..models.speech.tts.codec.breeze_tts2 import BreezeTTS2
from ..models.speech.tts.codec.echo import Echo, _encode_texts_batched
from ..models.speech.tts.codec.fish_15_decode import _recent
from ..models.speech.tts.flow.f5tts import _decode_mels

try:
    import torch
except ImportError:
    torch = None


class ProviderContracts(unittest.TestCase):
    def test_index_only_accepts_cloning(self):
        self.assertNotIn("default_voice", inspect.signature(IndexTTS25).parameters)
        self.assertIn("reference_audio", inspect.signature(IndexTTS25.__call__).parameters)

    def test_vibevoice_limits_do_not_depend_on_padding(self):
        texts = ["short", "x" * 25, "also short", "long prompt"]
        lengths = [35, 54, 22, 126]
        observed = {}
        groups = list(_generation_batches(texts, lengths, 150))
        for rows, width, limits in groups:
            self.assertLessEqual(width + max(limits), 150)
            for row, limit in zip(rows, limits, strict=True):
                single = list(_generation_batches([texts[row]], [lengths[row]], 150))
                self.assertEqual(single[0][2], [limit])
                observed[row] = limit
        self.assertEqual(observed, {0: 64, 1: 96, 2: 44, 3: 24})
        self.assertEqual([len(group[0]) for group in groups], [1, 3])
        with self.assertRaisesRegex(ValueError, "150 prompt tokens"):
            list(_generation_batches(["overlong"], [150], 150))


@unittest.skipIf(torch is None, "requires CPU torch")
class BatchedProviders(unittest.TestCase):
    def test_soprano_rejects_truncation_and_missing_sentences(self):
        engine = soprano.Soprano(Path("."))
        engine._llm = engine._decoder = object()
        engine._device = torch.device("cpu")

        def tokenize(prompts, **kwargs):
            self.assertFalse(kwargs["truncation"])
            return {"input_ids": torch.zeros((len(prompts), 513), dtype=torch.long)}

        engine._tokenizer = tokenize
        with self.assertRaisesRegex(ValueError, "512-token"):
            engine._generate_hidden_states(["x" * 513], [7])
        parts = [("a", 0, 0), ("b", 0, 1)]
        for length in (0, 1):
            states = [torch.ones(3, 2), torch.ones(length, 2)]
            with (
                patch.object(soprano, "_preprocess_texts", return_value=parts),
                patch.object(engine, "_generate_hidden_states", return_value=states),
                self.assertRaisesRegex(ValueError, "row 0, sentence 1"),
            ):
                engine(["a. b."], ["en"], [None], [9])

    def test_f5_only_decodes_mels_with_matching_boundaries_together(self):
        import numpy as np

        calls = []

        def decode(mel):
            calls.append(tuple(mel.shape))
            kernel = torch.ones(1, 1, 3)
            x = torch.nn.functional.conv1d(mel, kernel, padding=1)
            return torch.nn.functional.conv1d(x, kernel, padding=1)[:, 0]

        mels = [torch.arange(n, dtype=torch.float32)[None] + i for i, n in enumerate([3, 5, 3])]
        outputs = _decode_mels(SimpleNamespace(decode=decode), mels, 1)
        self.assertEqual(calls, [(2, 1, 3), (1, 1, 5)])
        for mel, actual in zip(mels, outputs, strict=True):
            np.testing.assert_array_equal(actual, decode(mel[None])[0].numpy())

    def test_breeze_missing_runtime_reports_the_upstream_package(self):
        with (
            patch.dict("sys.modules", {"breeze_infer.runtime": None}),
            self.assertRaisesRegex(ImportError, "official breeze-tts runtime"),
        ):
            BreezeTTS2(Path("."))._load()

    def test_echo_reserves_prefix_and_counts_utf8_bytes(self):
        limit = "a" * 760 + "é"
        ids, mask = _encode_texts_batched([limit, "hi"], "cpu")
        self.assertEqual(mask.sum(1).tolist(), [768, 8])
        self.assertEqual(ids[0, -2:].tolist(), list("é".encode()))
        with self.assertRaisesRegex(ValueError, "row 0.*768 normalized"):
            Echo(Path("."))([limit + "a", "hi"], ["en"] * 2, [None] * 2, [3, 5])

    def test_vibevoice_requires_eos_inside_the_row_budget(self):
        result = SimpleNamespace(
            sequences=torch.tensor([[9, 1, 3, 9, 9], [9, 2, 4, 5, 9]]),
            reach_max_step_sample=torch.tensor([False, False]),
        )
        _check_finished(result, width=2, limits=[2, 3], eos=9)
        with self.assertRaises(GenerationLimitError):
            _check_finished(result, width=2, limits=[2, 2], eos=9)
        result.sequences[1, -1] = 5
        with self.assertRaises(GenerationLimitError):
            _check_finished(result, width=2, limits=[2, 3], eos=9)

    def test_vibevoice_reference_noise_is_independent_of_padding_and_global_rng(self):
        def encode(tensor):
            scale = torch.randn(len(tensor), device=tensor.device, dtype=tensor.dtype)
            return scale[:, None, None] * torch.randn_like(tensor)

        before = torch.get_rng_state()
        group = _reference_encoder(encode, torch.tensor([13, 31]))(torch.empty(2, 9, 8))
        single = _reference_encoder(encode, torch.tensor([31]))(torch.empty(1, 4, 8))
        torch.testing.assert_close(group[1, :4], single[0], atol=0, rtol=0)
        self.assertFalse(torch.equal(group[0], group[1]))
        self.assertTrue(torch.equal(before, torch.get_rng_state()))

    def test_fish_context_keeps_complete_turns_without_repeating_the_first(self):
        parts = [torch.full((1, n), i) for i, n in enumerate((20, 50, 80, 40, 30, 20, 80))]

        def ids(history, opening):
            return [int(part[0, 0]) for part in _recent(history, opening)]

        self.assertEqual(ids(parts[:3], 865), [0, 1, 2])
        self.assertEqual(ids(parts, 865), [0, 1, 6])
        self.assertEqual(ids(parts, 824), [0, 1, 4, 5, 6])
        self.assertEqual(ids(parts, 0), list(range(7)))

    def test_openvoice_uses_melo_batch_without_intermediate_wav(self):
        base = OpenVoice(Path("."), default_voice="reader")
        self.assertIsInstance(base._base_tts, MeloTTS)
        calls = []

        def infer(phones, lengths, speakers, tones, langs, bert, features, **kwargs):
            calls.append((lengths.tolist(), speakers.tolist(), features[:, 0].tolist()))
            valid = torch.arange(phones.shape[-1]) < lengths[:, None, None]
            return features[:, :1] / 8, None, valid, None

        def clean(text, lang):
            return text, [1] * len(text), [0] * len(text), [1] * len(text)

        def intersperse(values, separator):
            return [separator] + [item for value in values for item in (value, separator)]

        def tokenize(texts, **kwargs):
            return {"attention_mask": torch.tensor([[1, 1], [1, 0]])}

        def encode(**kwargs):
            hidden = torch.tensor([[1.0, 2.0], [3.0, 0.0]])[:, :, None].expand(-1, -1, 768)
            return SimpleNamespace(hidden_states=(hidden, None, None))

        melo = base._base_tts
        melo._device, melo._dtype = torch.device("cpu"), torch.float32
        melo._bert_tokenizer = tokenize
        melo._bert_model = encode
        data = SimpleNamespace(
            sampling_rate=24000, hop_length=1, spk2id={"reader": 7, "other": 9}, add_blank=True
        )
        melo._model = SimpleNamespace(
            hps=SimpleNamespace(data=data),
            split_sentences_into_pieces=lambda text, lang, quiet: [text],
            symbol_to_id={},
            model=SimpleNamespace(infer=infer),
        )
        with patch.dict(
            "sys.modules",
            {
                "melo": SimpleNamespace(commons=SimpleNamespace(intersperse=intersperse)),
                "melo.text": SimpleNamespace(
                    cleaned_text_to_sequence=lambda phones, tones, *_: (phones, tones, tones)
                ),
                "melo.text.cleaner": SimpleNamespace(clean_text=clean),
            },
        ):
            waves = base(["ab", "c"], ["en"] * 2, [None, "other"], [None] * 2, [11, 12])
        self.assertEqual(calls, [([3, 5], [9, 7], [[3, 3, 3, 0, 0], [1, 1, 1, 2, 2]])])
        self.assertEqual([len(decode_wav_bytes(w)[0]) for w in waves], [5, 3])
        self.assertIsNone(base._converter)
