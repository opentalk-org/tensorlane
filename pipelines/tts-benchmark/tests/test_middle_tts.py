"""CPU checks for provider batching. No checkpoints are required."""

import unittest
from pathlib import Path
from types import SimpleNamespace

try:
    import torch
except ModuleNotFoundError as e:
    raise unittest.SkipTest("CPU PyTorch required for neural batching tests") from e

from ..models.audio.wav import decode_wav_bytes, encode_wav_bytes
from ..models.speech.tts.cloning.index_inference import _bigvgan_batch, _cfm_batch
from ..models.speech.tts.codec.miotts_01b import MioTTS01B
from ..models.speech.tts.inference import (
    chunk_seeds,
    exact_groups,
    ordered,
    row_noise,
    shared_reference,
    single_only,
    torch_override,
)
from ..models.speech.tts.multimodal.maya1 import _sampler


class MiddleTTS(unittest.TestCase):
    def test_noise_preserves_prefix_and_following_draw(self):
        def draw(seeds, length):
            with row_noise(seeds, "cpu"):
                first = torch.randn(len(seeds), 4, length)
                second = torch.randn_like(torch.empty(len(seeds), 10, 3))
            return first, second

        first, second = draw([13, 19], 11)
        short, following = draw([19], 4)
        torch.testing.assert_close(first[1:, :, :4], short, atol=0, rtol=0)
        torch.testing.assert_close(second[1:], following, atol=0, rtol=0)
        self.assertFalse(torch.equal(first[0], first[1]))

    def test_scoped_multinomial(self):
        def draw(seeds):
            weights = torch.ones((len(seeds), 30))
            with torch_override(torch.multinomial, _sampler(seeds, 6, "cpu")):
                return torch.cat([torch.multinomial(weights, 1) for _ in range(6)], dim=1)

        torch.testing.assert_close(draw([31, 37])[[1, 0]], draw([37, 31]))
        with (
            self.assertRaises(RuntimeError),
            torch_override(torch.multinomial, _sampler([1], 2, "cpu")),
        ):
            torch.multinomial(torch.ones(2, 4), 1)
        self.assertEqual(torch.multinomial(torch.ones(2, 4), 1).shape, (2, 1))

    def test_grouping_and_alignment(self):
        self.assertEqual(list(exact_groups([4, 5, 4, 6])), [[0, 2], [1], [3]])
        self.assertEqual(chunk_seeds([7, 9], [0, 1, 0])[::2], chunk_seeds([7], [0, 0]))
        with self.assertRaisesRegex(RuntimeError, "row 1"):
            ordered([b"a", None, b"c"])
        with self.assertRaises(NotImplementedError):
            single_only("fixed", ["a", "b"], [2, 3])

    def test_length_grouped_vocoder(self):
        decoder = torch.nn.Conv1d(2, 1, 3, padding=1, bias=False)
        torch.nn.init.constant_(decoder.weight, 0.1)
        widths = []
        decoder.register_forward_pre_hook(lambda module, args: widths.append(tuple(args[0].shape)))
        mels = torch.arange(36).reshape(3, 2, 6) / 36
        starts, ends = [1, 1, 2], [5, 4, 6]
        outputs = _bigvgan_batch(decoder, mels, starts, ends, 1)
        self.assertEqual(widths, [(2, 2, 4), (1, 2, 3)])
        for i, out in enumerate(outputs):
            expected = decoder(mels[i, :, starts[i] : ends[i]]) * 32767
            torch.testing.assert_close(out, expected)

    def test_cfm_silences_padding_and_prompt(self):
        class Estimator(torch.nn.Module):
            def setup_caches(self, max_batch_size, max_seq_length):
                self.width = max_batch_size

            def forward(self, x, prompt, lengths, times, styles, conditions):
                return x + 1

        estimator = Estimator()
        mel, prompts, lengths = _cfm_batch(
            SimpleNamespace(in_channels=2, estimator=estimator),
            [torch.zeros(1, n, 4) for n in (3, 6)],
            [torch.ones(1, 2, n) for n in (1, 2)],
            [torch.ones(1, 4)] * 2,
            [1, 2],
            cfm_steps=3,
            inference_cfg_rate=0.5,
            device=torch.device("cpu"),
            dtype=torch.float32,
        )
        self.assertEqual(estimator.width, 4)
        for row, (start, end) in enumerate(zip(prompts, lengths, strict=True)):
            self.assertEqual(mel[row, :, :start].count_nonzero(), 0)
            self.assertEqual(mel[row, :, end:].count_nonzero(), 0)
            self.assertGreater(mel[row, :, start:end].count_nonzero(), 0)

    def test_shared_reference(self):
        self.assertEqual(shared_reference("codec", [b"a", None, b"a"]), b"a")
        with self.assertRaises(NotImplementedError):
            shared_reference("codec", [b"a", b"b"])

    def test_mio_codec_groups_and_restores_order(self):
        class Codec(torch.nn.Module):
            config = SimpleNamespace(sample_rate=24000, use_wave_decoder=True)

            def __init__(self):
                super().__init__()
                self.global_encoder = torch.nn.AdaptiveAvgPool1d(1)
                self.decoder = torch.nn.Conv1d(1, 1, kernel_size=1, bias=False)
                torch.nn.init.ones_(self.decoder.weight)

            def _calculate_waveform_padding(self, length):
                return 0

            def forward_ssl_features(self, waveforms, padding):
                return None, waveforms[:, None, :]

            def forward_global(self, features):
                return self.global_encoder(features).flatten(1)

            def decode_token_indices(self, codes):
                return codes.unsqueeze(-1).float() / 16

            def _calculate_original_audio_length(self, width):
                return width

            def _calculate_target_stft_length(self, width):
                return width

            def forward_wave(self, content, embeddings, stft_length):
                return self.decoder(content.transpose(1, 2)).squeeze(1) + embeddings

        engine = MioTTS01B(Path("."), max_cache_entries=1)
        engine._device = torch.device("cpu")
        engine.codec = Codec()
        encoded, decoded = [], []
        engine.codec.global_encoder.register_forward_pre_hook(
            lambda module, args: encoded.append(len(args[0]))
        )
        engine.codec.decoder.register_forward_pre_hook(lambda module, args: decoded.append(len(args[0])))
        first, second = [encode_wav_bytes(torch.full((8,), value), 24000) for value in (0.25, 0.5)]
        voices = engine._voice_embeddings([first, second, first], [None] * 3)
        waves = engine._decode_tokens([[1, 1], [2], [3, 3]], voices)
        self.assertEqual(encoded, [2])
        self.assertEqual(decoded, [2, 1])
        self.assertEqual(
            [decode_wav_bytes(wav)[0].tolist() for wav in waves],
            [[0.3125, 0.3125], [0.625], [0.4375, 0.4375]],
        )

    def test_incompatible_requests_fail_before_loading(self):
        import inspect

        from ..models.speech.tts.acoustic.hojo_40m import Hojo40M
        from ..models.speech.tts.acoustic.hojo_80m import Hojo80M
        from ..models.speech.tts.acoustic.kittentts2 import KittenTTS2
        from ..models.speech.tts.cloning.metavoice import MetaVoice
        from ..models.speech.tts.cloning.miratts import MiraTTS
        from ..models.speech.tts.codec.outetts import OuteTTS
        from ..models.speech.tts.external.linnet import Linnet
        from ..models.speech.tts.multimodal.higgs_v3 import HiggsV3
        from ..models.speech.tts.multimodal.ming import Ming

        data = {
            "text": ["one", "two"],
            "language": ["en"] * 2,
            "seed": [1, 2],
            "voice_id": [None] * 2,
            "reference_audio": [b"first", b"second"],
            "reference_text": ["hello"] * 2,
        }
        for provider in [
            HiggsV3,
            Hojo40M,
            Hojo80M,
            KittenTTS2,
            Linnet,
            MetaVoice,
            Ming,
            MiraTTS,
            OuteTTS,
        ]:
            with self.subTest(provider=provider.__name__):
                op = provider(Path("."))
                with self.assertRaises(NotImplementedError):
                    op(**{key: data[key] for key in inspect.signature(op).parameters})
