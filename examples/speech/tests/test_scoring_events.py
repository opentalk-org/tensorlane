"""Audio-event scores on the CPU with a small random AST, against the model's feature extractor."""

import importlib.util
import math
import tempfile
import unittest

import numpy as np
from tests.test_scoring_waveforms import tone

LABELS = ["Speech", "Laughter", "Sigh", "Music", "Singing"]
NEEDED = ("torch", "torchaudio", "transformers", "scipy", "soundfile")


@unittest.skipUnless(all(importlib.util.find_spec(name) for name in NEEDED), "AST packages not installed")
class EventsTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import torch
        from transformers import ASTConfig, ASTFeatureExtractor, ASTForAudioClassification

        torch.manual_seed(0)
        cls.folder = tempfile.TemporaryDirectory()
        cls.addClassCleanup(cls.folder.cleanup)
        config = ASTConfig(
            hidden_size=32, num_hidden_layers=2, num_attention_heads=2, intermediate_size=64,
            id2label=dict(enumerate(LABELS)), label2id={label: i for i, label in enumerate(LABELS)},
        )  # fmt: skip
        cls.model = ASTForAudioClassification(config).eval()
        cls.model.save_pretrained(cls.folder.name)
        cls.extractor = ASTFeatureExtractor()
        cls.extractor.save_pretrained(cls.folder.name)

    def node(self, **config):
        from library.scoring.events import Events, EventsConfig

        return Events(EventsConfig(device="cpu", model=self.folder.name, revision="main", **config))

    def expected(self, samples, rate, labels):
        """4 s windows every 2 s through the feature extractor, on the CPU."""
        import torch
        from scipy.signal import resample_poly

        factor = math.gcd(rate, 16000)
        if rate != 16000:
            samples = resample_poly(samples, 16000 // factor, rate // factor).astype(np.float32)
        starts = list(range(0, max(1, len(samples) - 64000 + 1), 32000))
        if starts[-1] != max(0, len(samples) - 64000):
            starts.append(len(samples) - 64000)
        waves = [samples[start : start + 64000] for start in starts]
        inputs = self.extractor(waves, sampling_rate=16000, return_tensors="pt")
        with torch.inference_mode():
            scores = (
                self.model(**inputs).logits[:, [LABELS.index(label) for label in labels]].sigmoid().numpy()
            )
        ends = [(start + len(wave)) / 16000 for start, wave in zip(starts, waves, strict=True)]
        return [start / 16000 for start in starts], ends, scores

    def test_mixed_batch_matches_the_feature_extractor_window_by_window(self):
        clips = [
            tone(24000, 3.1, 1),
            tone(22050, 8.0, 2),
            tone(44100, 9.3, 3),
            tone(16000, 0.03, 4),
            tone(16000, 4.0),
        ]
        labels = ("Laughter", "Sigh", "Singing")
        node = self.node(labels=frozenset(labels), batch_windows=3, window_s=4.0, hop_s=2.0)
        self.assertEqual(node.labels, labels)
        results = node(clips)
        self.assertEqual([len(result.starts_s) for result in results], [1, 3, 4, 1, 1])
        for clip, result in zip(clips, results, strict=True):
            starts, ends, scores = self.expected(*clip, labels)
            self.assertEqual((result.status, result.labels), ("ok", labels))
            self.assertEqual((result.starts_s.tolist(), result.ends_s.tolist()), (starts, ends))
            np.testing.assert_allclose(result.scores, scores, atol=1e-5)
            np.testing.assert_array_equal(result.peaks, result.scores.max(axis=0))

    def test_all_labels_and_other_windows(self):
        result = self.node(window_s=10.0, hop_s=10.0)([tone(16000, 25.0)])[0]
        self.assertEqual(result.labels, tuple(LABELS))
        self.assertEqual(result.starts_s.tolist(), [0.0, 10.0, 15.0])
        self.assertEqual(result.scores.shape, (3, 5))

    def test_short_and_bad_items_do_not_fail_the_batch(self):
        bad = (np.array([0.1, np.nan] * 4000, np.float32), 16000)
        results = self.node()([tone(16000, 0.02), "/nonexistent.wav", bad, tone(16000, 0.5)])
        self.assertEqual([result.status for result in results], ["skipped", "error", "error", "ok"])
        self.assertEqual(results[2].error, "Audio contains nonfinite samples")

    def test_wrong_options_fail_at_construction(self):
        for config in (
            {"labels": frozenset({"Yodel"})},
            {"window_s": 11.0},
            {"hop_s": 0.0},
            {"batch_windows": 0},
        ):
            with self.assertRaises(ValueError):
                self.node(**config)

    def test_mel_filters_equal_kaldi(self):
        import torchaudio.compliance.kaldi as kaldi
        from library.scoring.events import mel_filters

        wanted = kaldi.get_mel_banks(128, 512, 16000.0, 20.0, 0.0, 100.0, -500.0, 1.0)[0]
        np.testing.assert_allclose(mel_filters(128, 16000)[:, :256].numpy(), wanted.numpy(), atol=5e-5)


if __name__ == "__main__":
    unittest.main()
