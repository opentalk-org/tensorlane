import importlib.util
import math
import struct
import tempfile
import unittest
import wave
from dataclasses import asdict
from pathlib import Path

from library import audio, asr, g2p, quality, sources, training
from library.files import inspect_audio
from library.learning import Resumed, drain
from library.types import Checkpoint, Model, TTSExample, Turn, Used, Word


class NodeTests(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)
        path = Path(self.folder.name)/"sample.wav"
        with wave.open(str(path), "wb") as out:
            out.setnchannels(1)
            out.setsampwidth(2)
            out.setframerate(8000)
            out.writeframes(b"".join(struct.pack("<h", int(1000*math.sin(i/10))) for i in range(32000)))
        self.audio = inspect_audio(path)

    def test_normalization(self):
        result = audio.normalize(self.audio, 16000, 1)
        self.assertEqual(result.sample_rate, 16000)
        self.assertEqual(result.channels, 1)
        self.assertAlmostEqual(result.duration, 4., places=3)

    def test_cut_excludes_overlap_and_keeps_stable_identity(self):
        words = [Word(str(i), i*.5, i*.5+.4) for i in range(8)]
        turns = [Turn("a", 0, 4), Turn("b", 1.0, 2.0)]
        result = list(audio.cut("recording", self.audio, words, turns, .5, 1.5))
        self.assertTrue(result)
        self.assertTrue(all(p.end <= 1 or p.start >= 2 for p in result))
        self.assertTrue(all(.5 <= p.duration <= 1.5 for p in result))
        second = list(audio.cut("recording", self.audio, words, turns, .5, 1.5))
        self.assertEqual([p.id for p in result], [p.id for p in second])
        self.assertTrue(all(abs(p.audio.duration-p.duration) < .002 for p in result))

    def test_text_disagreement(self):
        self.assertEqual(asr.disagreement(["Hello, world!", "hello world"], "en"), 0.)
        self.assertEqual(asr.disagreement(["a b", "a c"], "en"), .5)
        self.assertEqual(g2p.preprocess(" A\n <b>test</b> ", "en"), "A test")

    def test_split(self):
        first = training.assign_split("speaker-1", 42, .8, .1)
        self.assertEqual(first, training.assign_split("speaker-1", 42, .8, .1))
        with self.assertRaises(ValueError):
            training.assign_split("s", 42, .9, .2)

    def test_speaker_budget_first_come_and_resume(self):
        rows = [dict(id=str(i), key="s" if i % 2 == 0 else "t", duration=10) for i in range(6)]
        out = list(training.speaker_budget(rows, "key", 20))
        admitted = [r["id"] for r in out if isinstance(r, dict)]
        self.assertEqual(admitted, ["0", "1", "2", "3"])          # first come, 20 s per key
        self.assertEqual(out[-1], Used({"s": 20., "t": 20.}))
        # Resuming from totals after rows 0-1: the remaining rows see the earlier usage.
        resumed = list(training.speaker_budget(rows[2:], "key", 20, used=Used({"s": 10., "t": 10.})))
        self.assertEqual([r["id"] for r in resumed if isinstance(r, dict)], ["2", "3"])

    @unittest.skipUnless(importlib.util.find_spec("numpy") and importlib.util.find_spec("soundfile"), "ML extras not installed")
    def test_prosody_finds_pitch(self):
        features = audio.prosody(self.audio)
        self.assertAlmostEqual(2**features.f0_mean, 8000/(2*math.pi*10), delta=5)
        self.assertGreater(features.voiced_fraction, .9)
        self.assertEqual(len(features.vector()), 12)

    def test_hf_rows_to_common_format(self):
        row = {"audio": asdict(self.audio), "text": "hi", "spk": 7, "emotion": "Ang", "age": None}
        recording = sources.hf_recording(row, "org/x", "rev", "audio", "text", "spk")
        self.assertEqual((recording.source_group, recording.supplied_speaker), ("org/x:7", "7"))
        self.assertEqual(recording.extra, {"emotion": "Ang", "age": "null"})
        labeled = list(sources.hf_emotions(row, "audio", "emotion", "spk", "age", None))
        self.assertEqual([(v.emotion, v.age, v.speaker) for v in labeled], [("Ang", None, "7")])
        self.assertEqual(list(sources.hf_emotions(row, "audio", None, "spk", "age", None)), [])

    @unittest.skipUnless(importlib.util.find_spec("torch") and importlib.util.find_spec("soundfile"), "ML extras not installed")
    def test_tts_training_streams_resumes_exactly_and_evaluates(self):
        import torch
        torch.set_num_threads(1)
        config = {"checkpoint_every": 1, "shuffle_buffer": 2,
                  "architecture": {"width": 8, "n_fft": 64, "hop": 32, "sample_rate": 8000}}
        initial = Checkpoint(Model("reference-tts", "new", config=config))
        rows = [TTSExample(str(i), self.audio, ["h", "i"], "s", style, "low")
                for i, style in enumerate(["calm", "warm", "dry"])]
        # 5 steps over 3 rows: two passes (each `for` over a list starts again), with the
        # shuffle buffer carried across checkpoints.
        items, full = drain(training.tts(rows, [], initial, .001, 5, 42))
        self.assertEqual([c.step for c in items if isinstance(c, Checkpoint)], [1, 2, 3, 4, 5])
        _, first = drain(training.tts(rows, [], initial, .001, 2, 42))
        _, resumed = drain(training.tts(Resumed(rows, first), [], first, .001, 5, 42))
        self.assertEqual(resumed.step, 5)
        a = torch.load(Path(full.model.location)/"weights.pt", weights_only=True)
        b = torch.load(Path(resumed.model.location)/"weights.pt", weights_only=True)
        for key in a:
            self.assertTrue(torch.equal(a[key], b[key]), key)
        # New data is accepted on resume; changed optimizer settings are not.
        drain(training.tts(rows + rows, [], first, .001, 3, 42))
        with self.assertRaisesRegex(ValueError, "Resume settings changed"):
            drain(training.tts(rows, [], first, .002, 3, 42))
        with self.assertRaisesRegex(ValueError, "No training examples"):
            drain(training.tts([], [], initial, .001, 1, 42))
        evaluated = training.evaluate_tts(resumed, iter(rows[:1]))
        self.assertTrue(evaluated.report.is_file())
        self.assertTrue(math.isfinite(evaluated.metrics[0].value))

    @unittest.skipUnless(importlib.util.find_spec("torch") and importlib.util.find_spec("soundfile"), "ML extras not installed")
    def test_voice_classifier_trains_and_serves(self):
        import torch
        torch.set_num_threads(1)
        features = audio.prosody(self.audio)
        initial = Checkpoint(Model("prosody-classifier", "new", config={
            "labels": {"age": ["20s", "30s"], "gender": ["female", "male"]},
            "aliases": {"m": "male"}, "speaker_buckets": 4, "checkpoint_every": 2}))
        rows = [dict(features=asdict(features), age=34, gender="M", speaker="s1"),
                dict(features=features, age=None, gender=None, speaker=None)]
        items, final = drain(quality.train_voice(rows, initial, .01, 4, 42))
        self.assertEqual([c.step for c in items if isinstance(c, Checkpoint)], [2, 4])
        labels = quality.Classifier(final)([self.audio])[0]
        self.assertEqual(labels.labels, ["age:20s", "age:30s", "gender:female", "gender:male"])
        self.assertAlmostEqual(sum(labels.probabilities), 2., places=4)


if __name__ == "__main__":
    unittest.main()
