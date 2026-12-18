"""CPU checks for the numerical operations shared by multi-utterance decoders."""

import unittest

try:
    import torch
    from torch import nn
    from torch.nn import functional as F
except ImportError:
    torch = None

from ..models.speech.tts.autoregressive import causal_mask
from ..models.speech.tts.cloning.coqui_decoder import _residual, interpolate_valid


@unittest.skipIf(torch is None, "requires torch")
class BatchedDecoderTests(unittest.TestCase):
    def test_padded_prefix_attention_matches_native_causal_attention(self):
        generator = torch.Generator().manual_seed(7)
        q, k, v = torch.randn(3, 3, 2, 8, 4, generator=generator).unbind()
        starts = torch.tensor([4, 0, 7])
        padded = F.scaled_dot_product_attention(q, k, v, attn_mask=causal_mask(starts, 8))
        for row, start in enumerate(starts.tolist()):
            expected = F.scaled_dot_product_attention(
                q[row, :, start:], k[row, :, start:], v[row, :, start:], is_causal=True
            )
            torch.testing.assert_close(padded[row, :, start:], expected)

    def test_xtts_resampling_stops_at_each_endpoint(self):
        lengths = torch.tensor([8, 1, 23])
        x = torch.randn(3, 4, 23, generator=torch.Generator().manual_seed(8))
        # Deliberately leave nonzero junk in the padded tail.
        for scale in (4.0, 24000 / 22050):
            y, sizes = interpolate_valid(x, lengths, scale)
            for i, size in enumerate(sizes.tolist()):
                expected = F.interpolate(
                    x[i : i + 1, :, : lengths[i]],
                    scale_factor=scale,
                    mode="linear",
                    align_corners=False,
                )
                torch.testing.assert_close(y[i : i + 1, :, :size], expected, atol=1e-5, rtol=1e-5)
                self.assertEqual(y[i, :, size:].count_nonzero().item(), 0)
            x, lengths = y, sizes

    def test_xtts_residual_bias_cannot_cross_padded_boundary(self):
        lengths = torch.tensor([3, 13, 9])
        mask = torch.arange(13) < lengths[:, None, None]
        x = torch.randn(3, 2, 13, generator=torch.Generator().manual_seed(9)) * mask
        with torch.random.fork_rng(devices=[]):
            torch.manual_seed(7)
            block = nn.Module()
            block.convs1 = nn.ModuleList(
                nn.Conv1d(2, 2, 3, dilation=dilation, padding=dilation) for dilation in (1, 3)
            )
            block.convs2 = nn.ModuleList(nn.Conv1d(2, 2, 3, padding=1) for _ in range(2))
        actual = _residual(block, x, mask)
        for i, length in enumerate(lengths.tolist()):
            expected = x[i : i + 1, :, :length]
            for first, second in zip(block.convs1, block.convs2, strict=True):
                expected = expected + second(F.leaky_relu(first(F.leaky_relu(expected, 0.1)), 0.1))
            torch.testing.assert_close(actual[i : i + 1, :, :length], expected)
            self.assertEqual(actual[i, :, length:].count_nonzero().item(), 0)
