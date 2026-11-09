import unittest

from examples.speech.benchmark.metrics import pause_metrics, timestamp_words


class TimestampTests(unittest.TestCase):
    def test_subwords_preserve_polish_words_and_pause(self):
        words = timestamp_words(
            [
                dict(token="Dzie", start=0.0, end=0.2),
                dict(token="ń", start=0.2, end=0.3),
                dict(token=" dobry", start=0.3, end=0.7),
                dict(token=".", start=0.7, end=0.7),
                dict(token=" Pro", start=1.1, end=1.3),
                dict(token="szę", start=1.3, end=1.5),
            ]
        )
        self.assertEqual([word["word"] for word in words], ["Dzień", "dobry", "Proszę"])
        self.assertEqual(words[0]["end"], 0.3)
        self.assertEqual(words[2]["start"], 1.1)
        metrics, events = pause_metrics("Dzień dobry. Proszę.", words)
        self.assertAlmostEqual(metrics["dot_duration_mean_s"], 0.4)
        self.assertEqual(len(events), 1)

    def test_apostrophe_does_not_split_word(self):
        words = timestamp_words(
            [
                dict(token="Don", start=0.0, end=0.2),
                dict(token="'t", start=0.2, end=0.4),
                dict(token=" wait", start=0.5, end=0.8),
                dict(token="!", start=0.8, end=0.8),
            ]
        )
        self.assertEqual([word["word"] for word in words], ["Don't", "wait"])
        self.assertEqual(timestamp_words([]), [])
