"""The scoring nodes' inputs: ranges of waveforms and files, resampled like scipy's resample_poly."""

import importlib.util
import math
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import numpy as np


def tone(rate, seconds, seed=0):
    """A chirp with a little noise: mono float32 samples and their rate."""
    time = np.arange(int(rate * seconds)) / rate
    noise = np.random.default_rng(seed).standard_normal(len(time))
    return (0.3 * np.sin(2 * np.pi * (200 + 300 * time) * time) + 0.01 * noise).astype(np.float32), rate


@unittest.skipUnless(importlib.util.find_spec("torch"), "torch not installed")
class WaveformTests(unittest.TestCase):
    def setUp(self):
        self.pool = ThreadPoolExecutor(2)
        self.addCleanup(self.pool.shutdown)

    def test_ranges_equal_cuts_of_the_whole_recording_resampled_by_scipy(self):
        import soundfile as sf
        from library.scoring.waveforms import Resampler, open_source
        from scipy.signal import resample_poly

        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        resampler = Resampler(16000, "cpu")
        ranges, wanted = [], []
        for rate in (16000, 22050, 24000, 44100, 48000):
            samples, _ = tone(rate, 1.3, rate)
            path = Path(folder.name) / f"{rate}.wav"
            sf.write(path, samples, rate, subtype="FLOAT")
            factor = math.gcd(rate, 16000)
            whole = resample_poly(samples, 16000 // factor, rate // factor).astype(np.float32)
            for item in ((samples, rate), path):
                source = open_source(item)
                self.assertEqual(resampler.frames(source), len(whole))
                for start, stop in ((0, len(whole)), (777, 4000), (len(whole) - 301, len(whole))):
                    ranges.append((source, start, stop))
                    wanted.append(whole[start:stop])
        samples, lengths, failed = resampler(ranges, self.pool)
        self.assertEqual(failed, {})
        self.assertEqual(lengths.tolist(), [len(cut) for cut in wanted])
        for row, cut in zip(samples.numpy(), wanted, strict=True):
            np.testing.assert_allclose(row[: len(cut)], cut, atol=1e-6)
            self.assertFalse(row[len(cut) :].any())

    def test_bad_inputs_are_errors_of_their_own_rows(self):
        from library.scoring.waveforms import Resampler, open_source

        for item in (
            "/nonexistent.wav",
            (np.zeros((2, 8), np.float32), 16000),
            (np.zeros(0, np.float32), 16000),
        ):
            self.assertIsInstance(open_source(item), Exception)
        good = open_source(tone(8000, 0.1))
        bad = open_source((np.array([0.1, np.nan] * 400, np.float32), 8000))
        samples, _, failed = Resampler(16000, "cpu")([(bad, 0, 1600), (good, 0, 1600)], self.pool)
        self.assertEqual(failed, {0: "Audio contains nonfinite samples"})
        self.assertTrue(samples[1].abs().max() > 0.1)

    def test_cpu_quota_is_at_least_one(self):
        from library.scoring.waveforms import cpu_quota

        self.assertGreaterEqual(cpu_quota(), 1)


if __name__ == "__main__":
    unittest.main()
