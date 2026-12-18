"""Regression tests for scoring text and audio independently of batch composition."""

import unittest
from concurrent.futures import ThreadPoolExecutor
from math import gcd

import numpy as np
from scipy.signal import resample_poly

from ..models.speech.analysis.metrics import transcription
from ..models.speech.analysis.normalization import normalize_words
from ..models.speech.analysis.waveforms import Resampler, open_source


class TranscriptNormalization(unittest.TestCase):
    def test_numeric_reference_has_fixed_spoken_denominator(self):
        baseline = transcription("123", "123", "en")
        self.assertEqual(baseline, (0, 0, 0, 5, 0, 24, False, False))
        self.assertEqual(transcription("123", "one hundred and twenty-three", "en"), baseline)
        wrong = transcription("123", "124", "en")
        self.assertEqual(wrong[:4], (1, 0, 0, baseline[3]))
        self.assertGreater(wrong[4], 0)
        self.assertEqual(wrong[5], baseline[5])

    def test_ordinal_currency_and_time(self):
        for reference, heard, language in [
            ("November 2nd", "November second", "en"),
            ("€123.20", "€123.20", "en"),
            ("8:05", "ósmej zero pięć", "pl"),
            ("eight oh five", "8:05", "en"),
            ("A120", "A120", "en"),
            ("1 000 one thousand", "1,000 one thousand", "en"),
        ]:
            with self.subTest(reference=reference):
                counts = transcription(reference, heard, language)
                self.assertEqual(counts[:3], (0, 0, 0))
                self.assertEqual(counts[4], 0)

    def test_polish_foreign_words_and_acronyms_preserve_v(self):
        self.assertEqual(transcription("Bank VAT", "bank VAT", "pl")[:5], (0, 0, 0, 2, 0))
        self.assertEqual(transcription("VAT", "WAT", "pl")[:3], (1, 0, 0))
        self.assertEqual(transcription("dwa", "dva", "pl")[:3], (0, 0, 0))

    def test_grouped_number_retains_both_word_times(self):
        words = [
            {"word": "8", "start": 1.0, "end": 1.2},
            {"word": "462", "start": 1.2, "end": 1.9},
        ]
        reference = "eight thousand four hundred sixty two"
        result = normalize_words(words, reference, "en")
        self.assertEqual([item["word"] for item in result], reference.split())
        for item in result:
            self.assertEqual((item["start"], item["end"], item["span"]), (1.0, 1.9, 2))


class WaveformNormalization(unittest.TestCase):
    def test_coprime_rates_and_mixed_windows_match_full_recording(self):
        rate = 16000
        resampler = Resampler(rate, "cpu")
        random = np.random.default_rng(42)
        windows, expected = [], []
        for source_rate in [44101, 22050, 16000, 15999]:
            audio = random.standard_normal(2 * source_rate, dtype=np.float32)
            source = open_source((audio, source_rate))
            factor = gcd(rate, source_rate)
            reference = resample_poly(audio, rate // factor, source_rate // factor)
            for start, end in [(0, 1), (471, 30417), (len(reference) - 7, len(reference))]:
                windows.append((source, start, end))
                expected.append(reference[start:end])
        with ThreadPoolExecutor(2) as pool:
            samples, lengths, failed = resampler(windows, pool)
            self.assertEqual(failed, {})
            self.assertEqual(lengths.tolist(), list(map(len, expected)))
            for i, wanted in enumerate(expected):
                np.testing.assert_allclose(samples[i, : len(wanted)].numpy(), wanted, atol=2e-6, rtol=1e-5)
                self.assertFalse(samples[i, len(wanted) :].any())
            single, _, _ = resampler([windows[1]], pool)
            np.testing.assert_array_equal(single[0].numpy(), samples[1].numpy())
