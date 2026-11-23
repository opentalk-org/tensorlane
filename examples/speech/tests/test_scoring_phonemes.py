import copy
import unittest

import numpy as np
import torch
from library.scoring.phonemes import RATE, PhonemeConfig, RecognizePhonemes
from scipy.signal import resample_poly
from transformers import Wav2Vec2Config, Wav2Vec2FeatureExtractor, Wav2Vec2ForCTC


def noise(seconds, rate, seed):
    return (0.1 * np.random.default_rng(seed).standard_normal(int(seconds * rate)) + 0.05).astype(np.float32)


def tiny(layers=2, norm="layer"):
    torch.manual_seed(0)
    return Wav2Vec2ForCTC(
        Wav2Vec2Config(
            vocab_size=12,
            hidden_size=32,
            num_hidden_layers=layers,
            num_attention_heads=2,
            intermediate_size=64,
            conv_dim=(16,) * 7,
            feat_extract_norm=norm,
            do_stable_layer_norm=True,
            num_conv_pos_embeddings=16,
            num_conv_pos_embedding_groups=2,
            pad_token_id=0,
        )
    )


def node(model, **config):
    recognizer = RecognizePhonemes(PhonemeConfig(device="cpu", **config))
    recognizer.install(model)
    recognizer.vocabulary = [str(i) for i in range(12)]
    return recognizer


def at_16k(samples, rate):
    factor = np.gcd(rate, RATE)
    return (
        samples if rate == RATE else resample_poly(samples, RATE // factor, rate // factor).astype(np.float32)
    )


class PhonemeTests(unittest.TestCase):
    def test_a_padded_batch_matches_the_feature_extractor_and_each_item_alone(self):
        model = tiny().eval()
        # Its own front end replaces the model's; 1 s groups put each item in a group of its own.
        recognizer = node(copy.deepcopy(model), batch_seconds=1.0)
        items = [(noise(0.9, 16000, 1), 16000), (noise(0.31, 24000, 2), 24000), (noise(0.6, 44100, 3), 44100)]
        results = recognizer(items)
        extractor = Wav2Vec2FeatureExtractor(do_normalize=True, return_attention_mask=True)
        waves = [at_16k(*item) for item in items]
        with torch.inference_mode():
            inputs = extractor(waves, sampling_rate=16000, return_tensors="pt", padding=True)
            batch = model(**inputs).logits.log_softmax(-1).numpy()
            for result, wave, padded in zip(results, waves, batch, strict=True):
                alone = model(
                    **extractor([wave], sampling_rate=16000, return_tensors="pt")
                ).logits.log_softmax(-1)[0]
                self.assertEqual(result.status, "ok")
                self.assertEqual(result.log_probs.dtype, np.float16)
                self.assertEqual(result.log_probs.shape, tuple(alone.shape))
                np.testing.assert_allclose(result.log_probs, alone.numpy(), atol=3e-3)
                np.testing.assert_allclose(result.log_probs, padded[: len(alone)], atol=3e-3)
        self.assertEqual((results[0].blank, results[0].vocabulary[3]), (0, "3"))

    def test_windows_join_into_the_whole_recording(self):
        # Without encoder layers a frame sees only the positional convolution's 0.32 s.
        model = tiny(layers=0)
        item = (noise(3.37, 16000, 4), 16000)
        whole = node(model)([item])[0]
        windowed = node(model, window_s=1.0, context_s=0.4, batch_seconds=4.0)([item])[0]
        self.assertEqual(windowed.log_probs.shape, whole.log_probs.shape)
        np.testing.assert_allclose(windowed.log_probs, whole.log_probs, atol=3e-3)

    def test_a_group_norm_front_end_is_refused(self):
        with self.assertRaisesRegex(ValueError, "layer norm"):
            node(tiny(norm="group"))

    def test_a_bad_item_fails_alone(self):
        recognizer = node(tiny())
        results = recognizer(
            [(noise(0.02, 16000, 5), 16000), (noise(0.5, 16000, 6), 16000), "/nonexistent/clip.wav"]
        )
        self.assertEqual([r.status for r in results], ["error", "ok", "error"])
        self.assertIn("shorter than one frame", results[0].error)


if __name__ == "__main__":
    unittest.main()
