import unittest

import numpy as np
import torch
import torchaudio
from library.scoring.speaker import RATE, EmbedSpeaker, ResNet34, SpeakerConfig
from scipy.signal import resample_poly


def noise(seconds, rate, seed):
    return (0.1 * np.random.default_rng(seed).standard_normal(int(seconds * rate))).astype(np.float32)


def node(**config):
    torch.manual_seed(0)
    embedder = EmbedSpeaker(SpeakerConfig(device="cpu", **config))
    embedder.network = ResNet34().eval()
    return embedder


def reference(embedder, samples, rate):
    """The benchmark's unbatched path: (embedding, window embeddings) of one item."""
    if rate != RATE:
        factor = np.gcd(rate, RATE)
        samples = resample_poly(samples, RATE // factor, rate // factor).astype(np.float32)

    def embedding(audio):
        audio = np.pad(audio, (0, max(0, 8000 - len(audio))))
        features = torchaudio.compliance.kaldi.fbank(
            torch.from_numpy(audio)[None] * 32768,
            num_mel_bins=80,
            frame_length=25,
            frame_shift=10,
            sample_frequency=16000,
            window_type="hamming",
            dither=0,
        )
        features = features - features.mean(dim=0)
        with torch.inference_mode():
            vector = embedder.network(features.T[None], [len(features)])[0].numpy()
        return vector / np.linalg.norm(vector)

    positions = range(0, len(samples) - 3 * RATE + 1, RATE)
    return embedding(samples), [embedding(samples[p : p + 3 * RATE]) for p in positions]


class SpeakerTests(unittest.TestCase):
    def test_a_padded_batch_of_mixed_rates_matches_each_item_alone(self):
        embedder = node()
        items = [(noise(0.3, 16000, 1), 16000), (noise(4.2, 22050, 2), 22050), (noise(3.0, 16000, 3), 16000)]
        results = embedder(items)
        self.assertEqual([len(r.windows) for r in results], [0, 2, 1])
        for result, (samples, rate) in zip(results, items, strict=True):
            embedding, windows = reference(embedder, samples, rate)
            self.assertEqual(result.status, "ok")
            np.testing.assert_allclose(result.embedding, embedding, atol=2e-4)
            np.testing.assert_allclose(result.window_starts_s, np.arange(len(windows)))
            np.testing.assert_allclose(result.windows, np.array(windows).reshape(-1, 256), atol=2e-4)

    def test_a_long_recording_is_the_mean_of_its_windows(self):
        item = (noise(5.4, 16000, 4), 16000)
        whole = node()([item])[0]
        long = node(whole_s=3.0, batch_seconds=6.0)([item])[0]
        self.assertEqual(len(long.windows), 3)
        np.testing.assert_allclose(long.windows, whole.windows, atol=2e-4)
        mean = whole.windows.mean(0)
        np.testing.assert_allclose(long.embedding, mean / np.linalg.norm(mean), atol=2e-4)

    def test_folded_batch_norm_is_the_batch_norm(self):
        torch.manual_seed(1)
        network = ResNet34()
        state = {}
        for name, value in network.state_dict().items():
            if name.endswith("weight") and value.ndim == 4:
                stem = name.removesuffix(".weight")
                block = stem.split(".")
                if block[0] == "blocks":
                    layer, index = [(layer, i) for layer, n in enumerate((3, 4, 6, 3), 1) for i in range(n)][
                        int(block[1])
                    ]
                    conv, norm = {
                        "conv1": ("conv1", "bn1"),
                        "conv2": ("conv2", "bn2"),
                        "shortcut": ("shortcut.0", "shortcut.1"),
                    }[block[2]]
                    conv, norm = f"layer{layer}.{index}.{conv}", f"layer{layer}.{index}.{norm}"
                else:
                    conv, norm = "conv1", "bn1"
                channels = value.shape[0]
                state[conv + ".weight"] = torch.randn_like(value)
                state[norm + ".weight"], state[norm + ".bias"] = (
                    torch.rand(channels) + 0.5,
                    torch.randn(channels),
                )
                state[norm + ".running_mean"], state[norm + ".running_var"] = (
                    torch.randn(channels),
                    torch.rand(channels) + 0.5,
                )
        state["seg_1.weight"], state["seg_1.bias"] = torch.randn(256, 5120), torch.randn(256)
        network.load(state)
        x = torch.randn(2, 1, 80, 20)
        expected = torch.nn.functional.batch_norm(
            torch.nn.functional.conv2d(x, state["conv1.weight"], padding=1),
            state["bn1.running_mean"],
            state["bn1.running_var"],
            state["bn1.weight"],
            state["bn1.bias"],
        )
        with torch.inference_mode():
            np.testing.assert_allclose(network.conv1(x).numpy(), expected.numpy(), atol=1e-4)

    def test_a_bad_item_fails_alone(self):
        embedder = node()
        results = embedder(
            [(np.zeros((2, 100), np.float32), 16000), (noise(0.6, 16000, 5), 16000), "/nonexistent/clip.wav"]
        )
        self.assertEqual([r.status for r in results], ["error", "ok", "error"])
        self.assertAlmostEqual(float(np.linalg.norm(results[1].embedding)), 1.0, places=5)


if __name__ == "__main__":
    unittest.main()
