import unittest
from unittest import mock

import numpy as np
import torch
from library.scoring import mos
from library.scoring.mos import MosConfig, PredictMos


def speech(seconds, seed):
    generator = np.random.default_rng(seed)
    return generator.uniform(-0.6, 0.6, int(seconds * mos.RATE)).astype(np.float32)


def fake_network(config):
    """Depends on every input of every row, and on nothing else."""

    def network(wave, images):
        return 3 + wave.abs().mean(1) + images.mean(dim=(1, 2, 3, 4))

    return network


class Node(unittest.TestCase):
    def setUp(self):
        patch = mock.patch.object(mos, "load_network", fake_network)
        patch.start()
        self.addCleanup(patch.stop)

    def node(self, **options):
        node = PredictMos(MosConfig(device="cpu", **{"repetitions": 1, **options}))
        self.addCleanup(node.pool.shutdown)
        return node

    def test_scores_follow_the_audio_and_the_seed_not_the_batch(self):
        clips = [
            (speech(2.5, 1), mos.RATE),
            (speech(0.2, 2), mos.RATE),
            (speech(4.0, 3), mos.RATE),
        ]
        node = self.node()
        together = node(clips, [7, 8, 9])
        self.assertEqual([result.status for result in together], ["ok"] * 3)
        alone = [node([clip], [seed])[0] for clip, seed in zip(clips, [7, 8, 9], strict=True)]
        for one, other in zip(together, alone, strict=True):
            self.assertAlmostEqual(one.mos, other.mos, places=5)
        self.assertAlmostEqual(node(clips[::-1], [9, 8, 7])[2].mos, together[0].mos, places=5)
        self.assertNotAlmostEqual(node(clips[:1], [70])[0].mos, together[0].mos, places=5)
        self.assertEqual(len(together[0].windows), 1)
        self.assertAlmostEqual(together[0].windows[0].end_s, 2.5)

    def test_a_bad_item_fails_alone(self):
        broken = speech(1.0, 4)
        broken[100] = np.nan
        batch = [
            (speech(1.0, 6), mos.RATE),
            (broken, mos.RATE),
            (np.zeros(0, np.float32), mos.RATE),
            (speech(1.0, 8).reshape(2, -1), mos.RATE),
        ]
        results = self.node()(batch, [1, 2, 3, 4])
        self.assertEqual([result.status for result in results], ["ok", "error", "error", "error"])
        self.assertIn("nonfinite", results[1].error)
        self.assertIsNone(results[1].mos)

    def test_a_long_recording_is_the_weighted_mean_of_its_windows(self):
        recording = speech(5.0, 7)
        result = self.node(window_s=2.0)([(recording, mos.RATE)], [3])[0]
        bounds = [0, 26666 / 16000, 53333 / 16000, 5]
        self.assertEqual(
            [(window.start_s, window.end_s) for window in result.windows],
            list(zip(bounds, bounds[1:], strict=False)),
        )
        self.assertEqual(len({window.mos for window in result.windows}), 3)
        expected = sum(window.mos * (window.end_s - window.start_s) for window in result.windows) / 5
        self.assertAlmostEqual(result.mos, expected, places=6)
        # A window is scored as the same samples given as a clip, with the window's own draws.
        alone = self.node()
        alone.key = lambda seed, window: (3, 1)
        self.assertAlmostEqual(
            alone([(recording[26666:53333], mos.RATE)], [0])[0].mos, result.windows[1].mos, places=5
        )


class Parts(unittest.TestCase):
    def test_cuts_repeat_a_short_clip(self):
        clip = np.arange(1, 8, dtype=np.float32)
        samples = torch.zeros(2, 30)
        samples[0, :7] = torch.from_numpy(clip)
        samples[1] = torch.arange(30)
        cuts = mos.cut(samples, torch.tensor([7, 30]), torch.tensor([[5, 0], [3, 20]]), 10)
        np.testing.assert_array_equal(cuts[0, 0].numpy(), np.tile(clip, 3)[5:15])
        np.testing.assert_array_equal(cuts[1, 1].numpy(), np.arange(20, 30))

    def test_draws_stay_inside_the_repeated_clip(self):
        lengths = [1, 22400, 22401, 48000, 48001, 200000]
        wave, cuts, blend = mos.draw(lengths, [(5, i) for i in range(len(lengths))], 50)
        self.assertEqual((wave.shape, cuts.shape, blend.shape), ((6, 50), (6, 50, 2, 5), (6, 50, 2, 4)))
        for row, (length, wave_end, cut_end) in enumerate(
            zip(
                lengths, [1, 19200, 19203, 48000, 1, 152000], [1, 22400, 1, 25600, 25601, 177600], strict=True
            )
        ):
            self.assertTrue(((wave[row] >= 0) & (wave[row] < wave_end)).all(), length)
            self.assertTrue(((cuts[row] >= 0) & (cuts[row] < cut_end)).all(), length)
        self.assertGreater(len(np.unique(cuts[5])), 400)
        again = mos.draw(lengths[5:], [(5, 5)], 50)
        np.testing.assert_array_equal(again[1][0], cuts[5])
        np.testing.assert_array_equal(again[2][0], blend[5])

    def test_spectrogram_images(self):
        filters = mos.mel_filters()
        self.assertEqual(tuple(filters.shape), (512, 2049))
        self.assertTrue((filters >= 0).all())
        # Slaney normalisation: every band that holds a bin has about unit area in Hz.
        areas = filters.sum(1) * (mos.RATE / mos.N_FFT)
        self.assertTrue(((areas[100:] - 1).abs() < 0.2).all())

        with mock.patch.object(mos, "load_network", fake_network):
            node = PredictMos(MosConfig(device="cpu"))
            node.load()
        node.pool.shutdown()
        tone = torch.sin(2 * torch.pi * 1000 * torch.arange(mos.SPEC_SAMPLES) / mos.RATE)
        level = node.decibels(tone[None], node.windows[0])[0]
        self.assertEqual(tuple(level.shape), (512, 701))
        self.assertEqual(float(level.max()), 1.0)
        self.assertEqual(float(level.min()), 0.0)
        band = int(level[:, 350].argmax())
        centre = float((filters[band] * torch.linspace(0, 8000, 2049)).sum() / filters[band].sum())
        self.assertLess(abs(centre - 1000), 10)

        cuts = torch.randn(1, 2, 5, mos.SPEC_SAMPLES)
        blend = torch.tensor([[[1.0, 0.0, 0.5, 1.0], [1.0, 1.0, 1.0, 1.0]]])
        images = node.images(cuts, blend)
        self.assertEqual(tuple(images.shape), (1, 2, 4, 512, 512))
        # Weight 1 is the frame's shared cut alone, weight 0 the other cut alone.
        other = cuts.clone()
        other[0, 0, 1] = torch.randn(mos.SPEC_SAMPLES)
        changed = node.images(other, blend)
        self.assertTrue(torch.equal(changed[0, 0, 0], images[0, 0, 0]))
        other = cuts.clone()
        other[0, 0, 2] = torch.randn(mos.SPEC_SAMPLES)
        self.assertFalse(torch.equal(node.images(other, blend)[0, 0, 1], images[0, 0, 1]))


if __name__ == "__main__":
    unittest.main()
