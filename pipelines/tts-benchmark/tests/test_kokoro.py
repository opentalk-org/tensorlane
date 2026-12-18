"""Numerical probes for Kokoro's mixed-length decoder and per-chunk RNG."""

import os
import unittest
from pathlib import Path
from types import SimpleNamespace

import numpy as np
import torch

from ..models.audio.wav import decode_wav_bytes
from ..models.speech.tts.kokoro import Kokoro
from ..models.speech.tts.kokoro_decoder import adain, inverse, spectrum, valid


class DecoderBoundaries(unittest.TestCase):
    def setUp(self):
        self.enterContext(torch.random.fork_rng(devices=[]))
        torch.manual_seed(7)

    def test_padding_does_not_change_style_statistics(self):
        layer = SimpleNamespace(norm=torch.nn.InstanceNorm1d(5, affine=True), fc=torch.nn.Linear(3, 10))
        x = torch.randn(3, 5, 17)
        style = torch.randn(3, 3)
        lengths = torch.tensor([2, 17, 7])
        y = adain(layer, x, style, valid(x, lengths))
        for i, n in enumerate(lengths.tolist()):
            a, b = layer.fc(style[i]).chunk(2)
            expected = (1 + a[:, None]) * layer.norm(x[i, :, :n]) + b[:, None]
            torch.testing.assert_close(y[i, :, :n], expected, atol=1e-5, rtol=1e-5)
            self.assertEqual(y[i, :, n:].count_nonzero().item(), 0)

    def test_reflection_and_overlap_at_each_endpoint(self):
        stft = SimpleNamespace(filter_length=20, win_length=20, hop_length=5, window=torch.hann_window(20))
        lengths = torch.tensor([140, 180, 95])
        samples = torch.randn(3, 180)
        features = spectrum(stft, samples, lengths)
        logits = torch.randn_like(features)
        wave = inverse(stft, logits, lengths // 5 + 1)
        for i, n in enumerate(lengths.tolist()):
            expected = torch.stft(samples[i, :n], 20, 5, window=stft.window, return_complex=True)
            width = expected.size(-1)
            torch.testing.assert_close(features[i, :, :width], torch.cat([expected.abs(), expected.angle()]))
            magnitude, phase = logits[i, :, :width].chunk(2)
            expected = torch.istft(magnitude.exp() * torch.exp(phase.sin() * 1j), 20, 5, window=stft.window)
            torch.testing.assert_close(wave[i, :n], expected, atol=1e-6, rtol=1e-5)


@unittest.skipUnless(os.environ.get("KOKORO_WEIGHTS"), "set KOKORO_WEIGHTS to the Kokoro-82M snapshot")
class ReleasedKokoro(unittest.TestCase):
    def test_joint_prosody_and_waveform(self):
        engine = Kokoro(Path(os.environ["KOKORO_WEIGHTS"]))
        engine._load()
        texts = ["Hello.", "Please wait a moment.", "Thanks!"]
        voices = ["af_heart", "am_adam", "af_heart"]
        seeds = [13, 23, 43]
        columns = [texts, ["en"] * 3, voices, seeds]
        model = engine._model
        calls = []
        layers = {
            "bert": model.bert,
            "pitch": model.predictor.F0_proj,
            "amplitude": model.predictor.N_proj,
            "excitation": model.decoder.generator.m_source,
            "decoder": model.decoder.generator.conv_post,
        }
        handles = [
            layer.register_forward_pre_hook(
                lambda module, args, label=name: calls.append((label, len(args[0])))
            )
            for name, layer in layers.items()
        ]
        try:
            batch = engine(*columns)
        finally:
            for handle in handles:
                handle.remove()
        self.assertEqual(calls, [(label, 3) for label in layers])
        state = torch.get_rng_state()
        reverse = engine(*(values[::-1] for values in columns))
        self.assertTrue(torch.equal(state, torch.get_rng_state()))
        for i, clip in enumerate(batch):
            samples, rate = decode_wav_bytes(clip)
            self.assertEqual(rate, 24000)
            single = engine(*([values[i]] for values in columns))[0]
            (phonemes,) = engine._phonemize(texts[i], "a")
            with torch.random.fork_rng(devices=[]):
                torch.manual_seed(seeds[i])
                ref = model(phonemes, engine._voice_pack(voices[i])[len(phonemes) - 1]).numpy().clip(-1, 1)
            for expected in [
                decode_wav_bytes(reverse[-i - 1])[0],
                decode_wav_bytes(single)[0],
                ref,
            ]:
                self.assertEqual(samples.shape, expected.shape)
                # F0 rounding shifts harmonic phase slightly in float32.
                self.assertLess(float(np.sqrt(((samples - expected) ** 2).mean())), 0.001)
                self.assertGreater(float(np.corrcoef(samples, expected)[0, 1]), 0.999)
