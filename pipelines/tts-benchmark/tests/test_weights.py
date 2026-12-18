"""Integration with real checkpoints. Set SANO_WEIGHTS and optionally FULL_SPEECH=1."""

import dataclasses
import gc
import os
import sys
import unittest
from pathlib import Path

import numpy as np

from ..models.audio.wav import decode_wav_bytes
from ..models.speech.analysis.arrays import read
from ..models.speech.analysis.ecapa import ECAPA
from ..models.speech.analysis.emotion import Emotion
from ..models.speech.analysis.events import AudioSet
from ..models.speech.analysis.mos import UTMOS
from ..models.speech.analysis.nisqa import NISQA
from ..models.speech.analysis.phonemes import Phones
from ..models.speech.analysis.signal import JDC
from ..models.speech.analysis.speaker import WeSpeaker
from ..models.speech.analysis.transcript import Parakeet
from ..models.speech.analysis.vad import Silero
from ..models.speech.tts.sanotts_amy import SanoTTSAmySynthesis
from ..models.speech.tts.sanotts_heart_nano import SanoTTSHeartNanoSynthesis

TEXT = [
    "Hello.",
    "Please wait a moment.",
    "Thanks!",
    "Your telephone number is five four three.",
]
SEEDS = [13, 23, 43, 123]
ROOT = Path(os.environ.get("SANO_WEIGHTS", "."))


def compare(test, actual, expected):
    if isinstance(expected, bytes):
        np.testing.assert_allclose(read(actual), read(expected), atol=0.002, rtol=0.0001)
    elif dataclasses.is_dataclass(expected):
        compare(test, dataclasses.astuple(actual), dataclasses.astuple(expected))
    elif isinstance(expected, (list, tuple)):
        for a, b in zip(actual, expected, strict=True):
            compare(test, a, b)
    elif isinstance(expected, float):
        test.assertAlmostEqual(actual, expected, delta=0.0001)
    else:
        test.assertEqual(actual, expected)


@unittest.skipUnless(os.environ.get("SANO_WEIGHTS"), "set SANO_WEIGHTS to the two unpacked voice packs")
class RealWeights(unittest.TestCase):
    def test_synthesis(self):
        from sanotts import Synthesizer, nano_g2p

        for voice, op, stages in [
            (
                "amy-en-1p46m",
                SanoTTSAmySynthesis(),
                {
                    "_duration_forward_batched": "id_list",
                    "_acoustic_forward_batched": "id_list",
                    "_decoder_forward_batched": "frame_lens",
                },
            ),
            (
                "heartnano",
                SanoTTSHeartNanoSynthesis(),
                {"_forward_batch": "id_seqs", "_istft_and_dc_block": "spec"},
            ),
        ]:
            with self.subTest(voice=voice):
                weights = ROOT / voice
                cols = [[weights] * 4, TEXT, ["en"] * 4]
                if voice == "heartnano":
                    cols += [[None] * 4, SEEDS]
                calls = []

                def trace(frame, event, result, stages=stages, calls=calls):
                    name = frame.f_code.co_name
                    if event == "call" and name in stages and "sanotts_" in frame.f_code.co_filename:
                        calls.append((name, len(frame.f_locals[stages[name]])))

                old = sys.getprofile()
                try:
                    sys.setprofile(trace)
                    audio = op(*cols)
                finally:
                    sys.setprofile(old)
                self.assertEqual(calls, [(name, 4) for name in stages])
                self.assertEqual(audio[::-1], op(*(c[::-1] for c in cols)))
                native = Synthesizer(voice_dir=weights)
                for i, clip in enumerate(audio):
                    self.assertTrue(clip == op(*([c[i]] for c in cols))[0], f"batch changed row {i}")
                    if voice == "heartnano":
                        ids, _ = nano_g2p.phonemize(
                            TEXT[i],
                            vocabulary=native._vocabulary,
                            max_tokens=native._max_tokens,
                        )
                        expected = native.synthesize_ids(ids, seed=SEEDS[i])
                    else:
                        expected = native.synthesize(TEXT[i])
                    samples, rate = decode_wav_bytes(clip)
                    self.assertEqual(rate, native.sample_rate)
                    self.assertEqual(len(samples), len(expected.audio))
                    self.assertLess(float(np.sqrt(((samples - expected.audio) ** 2).mean())), 0.0001)

    @unittest.skipUnless(os.environ.get("FULL_SPEECH") == "1", "enable ten real scoring networks")
    def test_scoring(self):
        audio = SanoTTSAmySynthesis()(
            [ROOT] * 3,
            [TEXT[1], TEXT[2], "Your phone number is five four three."],
            ["en"] * 3,
        )
        for cls in (
            Silero,
            WeSpeaker,
            NISQA,
            JDC,
            Parakeet,
            ECAPA,
            UTMOS,
            AudioSet,
            Phones,
            Emotion,
        ):
            with self.subTest(model=cls.__name__):
                op = cls()

                def predict(items, model=op, cls=cls):
                    return model(items, [17] * len(items)) if cls is UTMOS else model(items)

                if cls is UTMOS:
                    (failed,) = op.predict([(np.full(8000, np.nan), 16000)], [17])
                    self.assertEqual(failed.status, "error")
                    self.assertIn("nonfinite", failed.error)
                batch = predict(audio)
                self.assertEqual(len(batch), len(audio))
                for actual, clip in zip(batch, audio, strict=True):
                    compare(self, actual, predict([clip])[0])
                del predict, op
                gc.collect()
