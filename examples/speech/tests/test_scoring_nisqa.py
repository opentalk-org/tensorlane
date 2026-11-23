"""NISQA on the CPU with a small random checkpoint, against the torchmetrics/librosa/scipy path."""

import hashlib
import importlib.util
import math
import tempfile
import unittest
import warnings
from pathlib import Path

import numpy as np
from tests.test_scoring_waveforms import tone

ARGS = dict(
    ms_fmax=20000, ms_n_fft=4096, ms_hop_length=0.01, ms_win_length=0.02, ms_n_mels=48, ms_seg_length=15,
    ms_seg_hop_length=4, ms_max_segments=1300, cnn_c_out_1=4, cnn_c_out_2=8, cnn_c_out_3=8, cnn_kernel_size=(3, 3),
    cnn_dropout=0.2, cnn_pool_1=[24, 7], cnn_pool_2=[12, 5], cnn_pool_3=[6, 3], td_sa_d_model=16, td_sa_nhead=1,
    td_sa_num_layers=2, td_sa_h=16, td_sa_dropout=0.1, pool_att_h=32, pool_att_dropout=0,
)  # fmt: skip
NEEDED = ("torch", "torchmetrics", "librosa", "scipy", "soundfile")


@unittest.skipUnless(all(importlib.util.find_spec(name) for name in NEEDED), "NISQA packages not installed")
class NisqaTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import torch
        from torchmetrics.functional.audio.nisqa import _NISQADIM

        torch.manual_seed(0)
        cls.folder = tempfile.TemporaryDirectory()
        cls.addClassCleanup(cls.folder.cleanup)
        cls.reference = _NISQADIM(ARGS).eval()
        # Fresh batch norms are the identity; give them statistics a wrong fold would show.
        for module in cls.reference.modules():
            if isinstance(module, torch.nn.BatchNorm2d):
                module.running_mean.normal_(0, 0.1)
                module.running_var.uniform_(0.5, 2)
        file = Path(cls.folder.name) / "checkpoint"
        torch.save({"args": ARGS, "model_state_dict": cls.reference.state_dict()}, file)
        cls.sha = hashlib.sha256(file.read_bytes()).hexdigest()
        file.rename(file.with_name(cls.sha + ".tar"))

    def node(self, **config):
        from library.scoring.nisqa import Nisqa, NisqaConfig

        return Nisqa(
            NisqaConfig(device="cpu", checkpoint_sha256=self.sha, cache=Path(self.folder.name), **config)
        )

    def expected(self, samples, rate):
        """The benchmark's path: scipy resampling, librosa mel segments on the CPU, one clip per call."""
        import torch
        from scipy.signal import resample_poly
        from torchmetrics.functional.audio.nisqa import _get_librosa_melspec, _segment_specs

        factor = math.gcd(rate, 48000)
        if rate != 48000:
            samples = resample_poly(samples, 48000 // factor, rate // factor).astype(np.float32)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            segments, count = _segment_specs(
                torch.from_numpy(_get_librosa_melspec(samples[None], 48000, ARGS)), ARGS
            )
        with torch.inference_mode():
            return self.reference(segments, count[None]).tolist()[0]

    def values(self, result):
        return [result.mos, result.noisiness, result.discontinuity, result.coloration, result.loudness]

    def test_mixed_batch_matches_the_reference_clip_by_clip(self):
        import soundfile as sf

        clips = [tone(24000, 1.1, 1), tone(22050, 2.4, 2), tone(48000, 0.4, 3), tone(16000, 3.0, 4)]
        path = Path(self.folder.name) / "clip.wav"
        sf.write(path, clips[1][0], clips[1][1], subtype="FLOAT")
        node = self.node()
        results = node([*clips, path])
        for clip, result in zip([*clips, clips[1]], results, strict=True):
            self.assertEqual(
                (result.status, result.checkpoint_sha256, len(result.windows)), ("ok", self.sha, 1)
            )
            np.testing.assert_allclose(self.values(result), self.expected(*clip), atol=2e-5)
        # Padding changes nothing: alone, a clip scores as it does next to longer ones.
        np.testing.assert_allclose(self.values(node([clips[2]])[0]), self.values(results[2]), atol=2e-5)

    def test_long_recording_is_scored_in_equal_windows(self):
        samples, rate = tone(16000, 2.5, 5)
        result = self.node(window_s=1.0, batch_audio_s=2.0)([(samples, rate)])[0]
        self.assertEqual(
            [(w.start_s, w.end_s) for w in result.windows], [(0, 5 / 6), (5 / 6, 10 / 6), (10 / 6, 2.5)]
        )
        whole = self.node()([(samples, rate)])[0]
        self.assertEqual(len(whole.windows), 1)
        for window in result.windows:
            # A window scores as its samples cut from the recording at 48 kHz do.
            cut = whole_at_48k(samples, rate)[round(window.start_s * 48000) : round(window.end_s * 48000)]
            np.testing.assert_allclose(self.values(window), self.expected(cut, 48000), atol=2e-5)
        np.testing.assert_allclose(result.mos, np.mean([w.mos for w in result.windows]), atol=1e-6)

    def test_short_and_bad_items_do_not_fail_the_batch(self):
        bad = (np.array([0.1, np.inf] * 4000, np.float32), 16000)
        results = self.node()([tone(16000, 0.1), "/nonexistent.wav", bad, tone(16000, 0.5)])
        self.assertEqual([result.status for result in results], ["skipped", "error", "error", "ok"])
        self.assertEqual(results[2].error, "Audio contains nonfinite samples")
        self.assertIsNone(results[0].mos)

    def test_window_outside_the_checkpoint_limits_fails_at_construction(self):
        for window_s in (0.1, 60.0):
            with self.assertRaises(ValueError):
                self.node(window_s=window_s)

    def test_mel_filters_equal_librosa(self):
        import librosa
        from library.scoring.nisqa import mel_filters

        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            wanted = librosa.filters.mel(sr=48000, n_fft=4096, n_mels=48, fmin=0.0, fmax=20000, norm="slaney")
        np.testing.assert_allclose(mel_filters(4096, 48, 20000).numpy(), wanted, atol=1e-8)


def whole_at_48k(samples, rate):
    from scipy.signal import resample_poly

    factor = math.gcd(rate, 48000)
    return resample_poly(samples, 48000 // factor, rate // factor).astype(np.float32)


if __name__ == "__main__":
    unittest.main()
