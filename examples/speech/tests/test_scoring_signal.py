import copy
import tempfile
import unittest
from pathlib import Path

import librosa
import numpy as np
import soundfile as sf
import torch
import torchaudio
from library.scoring.signal import F0_MIN, HOP, N_FFT, RATE, WINDOW, Pitch, SignalConfig, TrackSignal
from scipy.signal import resample_poly
from torch.nn.utils.rnn import pack_padded_sequence, pad_packed_sequence


def speech_like(seconds, rate, seed):
    """Tone bursts between silences, with a little noise."""
    random = np.random.default_rng(seed)
    time = np.arange(int(seconds * rate)) / rate
    bursts = (np.sin(2 * np.pi * 1.3 * time + seed) > 0.2).astype(np.float32)
    tone = np.sin(2 * np.pi * (110 + 40 * seed) * time)
    return ((0.4 * tone + 0.02 * random.standard_normal(len(time))) * bursts).astype(np.float32)


def node(**config):
    torch.manual_seed(0)
    tracker = TrackSignal(SignalConfig(device="cpu", **config))
    tracker.network = Pitch().eval()
    tracker.network.fuse()
    # Random weights regress near zero; these put frames on both sides of the voicing limit.
    with torch.no_grad():
        tracker.network.classifier.weight.mul_(300)
        tracker.network.classifier.bias.fill_(F0_MIN - 2.5)
    return tracker


def reference(tracker, samples, rate):
    """One item through the benchmark's unbatched code path."""
    if rate != RATE:
        factor = np.gcd(rate, RATE)
        samples = resample_poly(samples, RATE // factor, rate // factor).astype(np.float32)
    audio = torch.from_numpy(samples)
    to_mel = torchaudio.transforms.MelSpectrogram(n_mels=80, n_fft=N_FFT, win_length=WINDOW, hop_length=HOP)
    with torch.inference_mode():
        mel = (torch.log(to_mel(audio) + 1e-5) + 4) / 4
        f0 = tracker.network(mel.T[None], [mel.shape[1]])[0].numpy()
        frames = torch.nn.functional.pad(audio[None], (WINDOW // 2, WINDOW // 2), mode="reflect")[0]
        rms = frames.unfold(0, WINDOW, HOP).pow(2).mean(-1).sqrt().numpy()
    speech = librosa.effects.split(samples, top_db=35, frame_length=1536, hop_length=240) / RATE
    return np.where(f0 > F0_MIN, f0, np.nan), 20 * np.log10(np.maximum(rms[: len(f0)], 1e-6)), speech


class SignalTests(unittest.TestCase):
    def check(self, result, expected):
        f0, energy, speech = expected
        self.assertEqual(result.status, "ok")
        self.assertEqual(result.hop_s, HOP / RATE)
        self.assertTrue(np.isnan(f0).any() and not np.isnan(f0).all())
        np.testing.assert_allclose(result.f0_hz, f0, atol=5e-3, equal_nan=True)
        np.testing.assert_allclose(result.energy_db, energy, atol=1e-3)
        np.testing.assert_allclose(result.speech, speech.reshape(-1, 2), atol=1e-9)

    def test_the_fused_lstm_is_the_bilstm_on_packed_items(self):
        torch.manual_seed(0)
        network = Pitch().eval()
        bilstm = copy.deepcopy(network.bilstm_classifier)
        network.fuse()
        x, lengths = torch.randn(3, 9, 512), [9, 4, 6]
        with torch.inference_mode():
            packed = pack_padded_sequence(x, torch.tensor(lengths), batch_first=True, enforce_sorted=False)
            expected, _ = pad_packed_sequence(bilstm(packed)[0], batch_first=True, total_length=9)
            fused = network.recur(x, lengths)
        for row, length in enumerate(lengths):
            torch.testing.assert_close(fused[row, :length], expected[row, :length], atol=1e-6, rtol=0)

    def test_a_padded_batch_of_mixed_rates_matches_each_item_alone(self):
        tracker = node()
        items = [
            (speech_like(1.9, 24000, 1), 24000),
            (speech_like(0.7, 44100, 2), 44100),
            (speech_like(1.2, 16000, 3), 16000),
        ]
        results = tracker(items)
        for result, (samples, rate) in zip(results, items, strict=True):
            self.check(result, reference(tracker, samples, rate))

    def test_a_file_gives_the_tracks_of_its_samples(self):
        tracker = node()
        samples = speech_like(1.0, 22050, 4)
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "clip.wav"
            sf.write(path, samples, 22050, subtype="FLOAT")
            from_file, from_samples = tracker([path, (samples, 22050)])
        np.testing.assert_array_equal(from_file.f0_hz, from_samples.f0_hz)
        np.testing.assert_array_equal(from_file.energy_db, from_samples.energy_db)
        np.testing.assert_array_equal(from_file.speech, from_samples.speech)

    def test_windows_with_full_context_match_the_whole_recording(self):
        item = (speech_like(4.3, 24000, 5), 24000)
        whole = node()([item])[0]
        windowed = node(window_s=1.0, context_s=10.0, batch_seconds=4.0)([item])[0]
        np.testing.assert_allclose(windowed.f0_hz, whole.f0_hz, atol=5e-3, equal_nan=True)
        np.testing.assert_allclose(windowed.energy_db, whole.energy_db, atol=1e-4)
        np.testing.assert_array_equal(windowed.speech, whole.speech)

    def test_short_context_changes_only_pitch(self):
        item = (speech_like(3.0, 48000, 6), 48000)
        whole = node()([item])[0]
        windowed = node(window_s=1.0, context_s=0.25)([item])[0]
        self.assertEqual(len(windowed.f0_hz), len(whole.f0_hz))
        np.testing.assert_allclose(windowed.energy_db, whole.energy_db, atol=1e-4)
        np.testing.assert_array_equal(windowed.speech, whole.speech)

    def test_a_bad_item_fails_alone(self):
        tracker = node()
        good = (speech_like(0.5, 24000, 7), 24000)
        broken = (np.full(4000, np.nan, np.float32), 24000)
        silent = (np.zeros(4000, np.float32), 24000)
        results = tracker(
            ["/nonexistent/clip.wav", good, (np.zeros(1024, np.float32), 24000), broken, silent]
        )
        self.assertEqual([r.status for r in results], ["error", "ok", "skipped", "error", "ok"])
        self.assertIn("nonfinite", results[3].error)
        self.assertEqual(len(results[4].speech), 0)
        self.check(results[1], reference(tracker, *good))


if __name__ == "__main__":
    unittest.main()
