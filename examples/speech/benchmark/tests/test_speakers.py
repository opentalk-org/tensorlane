import tempfile
import unittest
from pathlib import Path

import numpy as np
import soundfile as sf

from examples.speech.benchmark.speakers import compare_speakers


def spectrum(path):
    audio, _ = sf.read(path)
    power = np.abs(np.fft.rfft(audio))
    frequencies = np.fft.rfftfreq(len(audio), 1 / 16000)
    return [float(power[frequencies < 300].sum()), float(power[frequencies >= 300].sum())]


class SpeakerTests(unittest.TestCase):
    def test_typed_independent_encoders_and_disjoint_reference_controls(self):
        import fieldgraph as fg

        with tempfile.TemporaryDirectory() as directory:
            samples = []
            for speaker, frequency in [("low", 200), ("high", 500)]:
                path = Path(directory) / (speaker + ".wav")
                wave = np.sin(np.arange(32000) * 2 * np.pi * frequency / 16000) * 0.2
                sf.write(path, wave, 16000)
                for seed in (42, 43):
                    samples.append(
                        dict(
                            id=f"{speaker}-{seed}",
                            speaker=speaker,
                            audio=str(path),
                            status="ok",
                            model="fixture",
                            language="en",
                            case_id="one",
                            seed=seed,
                            measurements={"voice": {"details": {"reference_audio": str(path)}}},
                        )
                    )
            samples.append(dict(samples[0], id="native", speaker="native", measurements={}))
            result = compare_speakers(
                {"samples": samples},
                {"first": spectrum, "second": spectrum},
                output_dir=Path(directory) / "comparison",
            )
            self.assertEqual(result["summary"]["first"]["samples"], 5)
            self.assertEqual(result["summary"]["first"]["referenced_samples"], 4)
            self.assertEqual(result["summary"]["first"]["reference_top1"], 1)
            self.assertEqual(result["summary"]["first"]["target_top1"], 1)
            p = fg.project("speaker-comparison", store=result["store"])
            rows = p.sql("SELECT encoder_first, encoder_second, encoder_first_score FROM audio").to_pylist()
            self.assertEqual(len(rows), 11)
            self.assertEqual(len(rows[0]["encoder_first"]["vector"]), 2)
            native = next(r for r in result["rows"] if r["id"] == "native")
            self.assertIsNone(native["encoder_first_score"]["target"])
