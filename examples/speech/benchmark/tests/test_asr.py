import unittest
from pathlib import Path

from examples.speech.benchmark.alignment import tokens
from examples.speech.benchmark.metrics import (
    edit_distance,
    normalize,
    pause_metrics,
    timestamp_words,
    transcript_metrics,
)
from examples.speech.benchmark.types import (
    GeneratedAudio,
    Interval,
    Phonemes,
    SignalTrack,
    Token,
    Transcript,
    WordPhones,
)


def score(hypothesis, reference):
    """The transcript metrics of a model output that heard `hypothesis`."""
    heard = [Token(" " * bool(i) + w, i * 0.1, i * 0.1 + 0.06) for i, w in enumerate(hypothesis.split())]
    (row,) = transcript_metrics(
        ["en"],
        [[reference]],
        [GeneratedAudio(Path("clip.wav"), "ok", None, 0.0, duration_s=10.0)],
        [Transcript("ok", hypothesis, heard)],
        [SignalTrack("ok", 0.01, [], [], [Interval(0.0, 10.0)])],
        [Phonemes("", [WordPhones(word, ["a"]) for word in sorted(set(tokens(reference)))])],
    )
    return row


class TranscriptMarkTests(unittest.TestCase):
    def marks(self, hypothesis, reference):
        return {m.word: (m.expected, m.missing) for m in score(hypothesis, reference).word_marks or []}

    def test_digits_matching_the_spoken_reference_are_not_marked(self):
        reference = (
            "The balance is one hundred twenty three euros and forty five cents. The fee is two euros."
        )
        row = score("The balance is 123 euros and forty-five cents. The fee is 2 euros.", reference)
        self.assertEqual((row.wer, row.word_marks), (0.0, None))

    def test_a_date_and_time_in_digits_matches_the_spoken_reference(self):
        reference = (
            "The visit is scheduled for November second, twenty twenty six, at eight oh five. Does that work?"
        )
        for time in ("805", "8.05", "8:05"):
            row = score(
                f"The visit is scheduled for November 2nd, 2026 at {time}. Does that work?", reference
            )
            self.assertEqual((row.wer, row.cer, row.word_marks), (0.0, 0.0, None), time)
        row = score("The visit is scheduled for November 2nd, 2026 at 8.15. Does that work?", reference)
        self.assertEqual(sorted(self.marks(row.hypothesis, reference)), [9])
        self.assertGreater(row.cer, 0.04)

    def test_extra_replaced_and_missing_words_are_marked(self):
        self.assertEqual(self.marks("Thanks. Thanks.", "Thanks!"), {0: ("", [])})
        self.assertEqual(
            self.marks("The fee is 3 euros and cents.", "The fee is two euros and fifty cents."),
            {3: ("two euros", []), 4: ("two euros", []), 6: (None, ["fifty"])},
        )
        self.assertEqual(self.marks("The fee", "The fee is two"), {2: (None, ["is", "two"])})

    def test_marked_errors_are_the_minimum_edit_distance(self):
        reference = "Your order number is eight thousand four hundred sixty two. Pay 5 euros."
        for hypothesis in [
            "Your order number is 8462. Pay five euros.",
            "Your order order is eight thousand four sixty-two.",
            "Number eight thousand hundred sixty two pay pay 6 euros now",
        ]:
            row = score(hypothesis, reference)
            distance = edit_distance(normalize(reference).split(), row.normalized_hypothesis.split())
            self.assertEqual(row.word_errors, distance, hypothesis)
            self.assertEqual(bool(row.word_marks), distance > 0, hypothesis)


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

    def test_a_clip_shorter_than_the_mel_padding_has_no_signal_track(self):
        import tempfile

        import numpy as np
        import soundfile
        import torch

        from examples.speech.benchmark import jdc
        from examples.speech.benchmark.models import TrackSignal

        node = TrackSignal({})
        node.model = lambda mel: torch.full((1, mel.shape[-1]), 100.0)
        with tempfile.TemporaryDirectory() as scratch:
            clips = []
            for name, length in (("short", 836), ("long", jdc.SAMPLE_RATE)):
                path = Path(scratch) / f"{name}.wav"
                soundfile.write(path, 0.1 * np.sin(np.arange(length) / 20).astype("float32"), jdc.SAMPLE_RATE)
                clips.append(GeneratedAudio(path, "ok", None, 0.0, duration_s=length / jdc.SAMPLE_RATE))
            short, long = node(clips)
        self.assertEqual((short.status, long.status), ("skipped", "ok"))

    def test_a_clip_shorter_than_one_feature_frame_has_no_event_scores(self):
        import tempfile

        import numpy as np
        import soundfile

        from examples.speech.benchmark.models import TagEvents

        node = TagEvents({})
        node.model, node.tags = object(), []
        with tempfile.TemporaryDirectory() as scratch:
            path = Path(scratch) / "short.wav"
            soundfile.write(path, np.zeros(372, "float32"), 16000)
            (scores,) = node([GeneratedAudio(path, "ok", None, 0.0, duration_s=372 / 16000)])
        self.assertEqual(scores.status, "skipped")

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
