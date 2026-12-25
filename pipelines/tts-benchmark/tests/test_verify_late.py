"""Small CPU probes at the actual provider boundaries. No weights or downloads."""

import os
import unittest
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

try:
    import torch
except ModuleNotFoundError as e:
    raise unittest.SkipTest("CPU PyTorch required for neural batching tests") from e

from ..models.audio.wav import decode_wav_bytes, encode_wav_bytes
from ..models.common.runtime import GenerationLimitError
from ..models.speech.tts.cloning.omnivoice import OmniVoice
from ..models.speech.tts.codec.parler import _CodeGeneration, _decode_codes
from ..models.speech.tts.moss_tts_nano import MossTTSNano
from ..models.speech.tts.moss_tts_nano_voices import MossTTSNanoVoices
from ..models.speech.tts.provider_batches import excitation_noise


def projection(inputs, outputs, calls):
    layer = torch.nn.Conv1d(inputs, outputs, 1, bias=False)
    torch.nn.init.ones_(layer.weight)
    layer.register_forward_pre_hook(lambda module, args: calls.append(tuple(args[0].shape)))
    return layer


class CodecBatches(unittest.TestCase):
    def test_moss_ragged_encode_decode_and_cache_order(self):
        calls = []
        encoder = projection(2, 3, calls)
        decoder = projection(3, 2, calls)

        def pack(rows):
            lengths = torch.tensor([x.shape[1] for x in rows])
            batch = torch.nn.utils.rnn.pad_sequence([x.T for x in rows], batch_first=True)
            return batch.transpose(1, 2), lengths

        def encode(waves, num_quantizers, chunk_duration):
            batch, lengths = pack(waves)
            codes = (encoder(batch) * 8).long().transpose(0, 1)
            return SimpleNamespace(audio_codes=codes, audio_codes_lengths=lengths)

        def decode(rows, num_quantizers, chunk_duration):
            batch, lengths = pack(rows)
            return SimpleNamespace(audio=decoder(batch.float()), audio_lengths=lengths)

        op = MossTTSNano(Path("."), max_cache_entries=1)
        op.codec_channels = 2
        op.model = SimpleNamespace(
            device=torch.device("cpu"),
            config=SimpleNamespace(n_vq=3),
            _audio_tokenizer_inference_context=lambda codec, device: nullcontext(),
        )
        op.codec = SimpleNamespace(batch_encode=encode, batch_decode=decode)
        first = encode_wav_bytes(torch.full((5,), 0.125), op.sample_rate)
        second = encode_wav_bytes(torch.full((9,), 0.25), op.sample_rate)
        codes = op._reference_codes([first, second, first])
        audio = op._decode_frames_batched(codes, 3, op.model.device)
        self.assertEqual(calls, [(2, 2, 9), (3, 3, 9)])
        self.assertEqual([x.shape for x in audio], [(2, 5), (2, 9), (2, 5)])
        self.assertEqual([x.mean().item() for x in audio], [6, 12, 6])
        op._reference_codes([second])
        self.assertEqual(len(calls), 2)
        with self.assertRaises(GenerationLimitError):
            op._decode_frames_batched([torch.zeros(op.max_new_frames, 3)], 3, op.model.device)

    def test_omnivoice_mixed_presets_references_and_transcripts(self):
        calls = []
        encoder = projection(1, 2, calls)
        op = OmniVoice(Path("."))
        op._device = torch.device("cpu")
        op._config = SimpleNamespace(preprocess_prompt=False)

        def preprocess(text, language, instruct):
            self.assertEqual(instruct, ["low", None, None, None])
            return SimpleNamespace(
                texts=text,
                ref_texts=[None] * 4,
                ref_audio_tokens=[None] * 4,
                ref_rms=[None] * 4,
                target_lens=[7] * 4,
            )

        op._model = SimpleNamespace(
            _preprocess_all=preprocess,
            _estimate_target_tokens=lambda text, transcript, frames: frames + len(transcript),
            sampling_rate=24000,
            audio_tokenizer=SimpleNamespace(
                config=SimpleNamespace(hop_length=4),
                device=op._device,
                encode=lambda batch: SimpleNamespace(audio_codes=encoder(batch)),
            ),
        )
        first = encode_wav_bytes(torch.full((9,), 0.25), 24000)
        second = encode_wav_bytes(torch.full((11,), 0.5), 24000)
        with patch.dict(
            "sys.modules",
            {
                "omnivoice.utils.audio": SimpleNamespace(remove_silence=None),
                "omnivoice.utils.text": SimpleNamespace(add_punctuation=None),
            },
        ):
            task = op._prepare_task(
                ["read"] * 4,
                ["en"] * 4,
                ["low"] * 4,
                [None, first, second, first],
                [None, "hello", "one", "two words"],
            )
        self.assertEqual(calls, [(2, 1, 8)])
        self.assertEqual(task.ref_rms, [None, 0.25, 0.5, 0.25])
        self.assertEqual(task.target_lens, [7, 13, 11, 17])
        self.assertEqual(task.ref_texts, [None, "hello", "one", "two words"])
        self.assertIsNone(task.ref_audio_tokens[0])
        torch.testing.assert_close(task.ref_audio_tokens[1], task.ref_audio_tokens[3])

    def test_parler_removes_delays_and_buckets_before_dac(self):
        calls = []
        conv = projection(2, 1, calls)

        def decode(audio_codes, audio_scales):
            self.assertEqual(audio_codes.shape[0], 1)
            self.assertEqual(len(audio_scales), audio_codes.shape[1])
            return SimpleNamespace(audio_values=conv(audio_codes[0].float()))

        class Composite:
            use_audio_scales = True
            use_4dim_audio_codes = True
            audio_encoder = SimpleNamespace(config=SimpleNamespace(codebook_size=10), decode=decode)
            decoder = SimpleNamespace(
                num_codebooks=2,
                apply_delay_pattern_mask=lambda samples, mask: samples.clamp(max=mask),
            )

            def generate(self, return_dict_in_generate):
                self._sample(decoder_delay_pattern_mask=12)
                raise AssertionError("Reached serial DAC branch")

            def _sample(self, decoder_delay_pattern_mask):
                return torch.tensor(
                    [
                        [11, 1, 2, 3, 10, 10],
                        [11, 11, 4, 5, 6, 10],
                        [11, 2, 10, 10, 10, 10],
                        [11, 11, 3, 10, 10, 10],
                        [11, 9, 8, 7, 10, 10],
                        [11, 11, 1, 2, 3, 10],
                    ]
                )

        class Model(_CodeGeneration, Composite):
            pass

        model = Model()
        delayed = model.generate_codes()
        result = _decode_codes(model, delayed, rows=3, limit=9)
        self.assertEqual(calls, [(2, 2, 3), (1, 2, 1)])
        self.assertEqual([row.tolist() for row in result], [[5, 7, 9], [5], [10, 10, 10]])
        with self.assertRaises(GenerationLimitError):
            _decode_codes(model, delayed, rows=3, limit=6)

    def test_styletts_excitation_does_not_depend_on_neighbor_or_global_rng(self):
        def draw(seeds):
            with excitation_noise([torch.Generator().manual_seed(x) for x in seeds]):
                phase = torch.rand(len(seeds), 4, device="cpu")
                return phase[:, None] + torch.randn_like(torch.empty(len(seeds), 8, 4))

        state = torch.get_rng_state()
        joint = draw([3, 5, 11])
        torch.testing.assert_close(joint[[2, 0, 1]], torch.cat([draw([11]), draw([3]), draw([5])]))
        self.assertTrue(torch.equal(state, torch.get_rng_state()))


@unittest.skipUnless(os.environ.get("MOSS_WEIGHTS"), "set MOSS_WEIGHTS to the MOSS-TTS-Nano bundle")
class ReleasedMoss(unittest.TestCase):
    def compare_rows(self, engine, voices):
        import numpy as np

        engine._load()
        widths = {"encode": [], "transformer": [], "decode": []}
        hooks = [
            engine.codec.encoder[0].register_forward_pre_hook(
                lambda module, args: widths["encode"].append(args[0].size(0))
            ),
            engine.model.transformer.register_forward_pre_hook(
                lambda module, args, kwargs: widths["transformer"].append(kwargs["inputs_embeds"].size(0)),
                with_kwargs=True,
            ),
            engine.codec.decoder[0].register_forward_pre_hook(
                lambda module, args: widths["decode"].append(args[0].size(0))
            ),
        ]
        rows = [["Hello.", "Please wait here."], ["en", "en"], voices, [17, 43]]
        try:
            batch = engine(*rows)
        finally:
            for hook in hooks:
                hook.remove()
        self.assertEqual(widths["encode"], [] if isinstance(engine, MossTTSNanoVoices) else [2])
        self.assertEqual(set(widths["transformer"]), {2})
        self.assertEqual(widths["decode"], [2])
        reverse = engine(*(column[::-1] for column in rows))
        for i, clip in enumerate(batch):
            actual, rate = decode_wav_bytes(clip)
            self.assertEqual(rate, 48000)
            self.assertGreater(float(np.max(np.abs(actual))), 0.001)
            singleton = engine(*([column[i]] for column in rows))[0]
            for other in (reverse[1 - i], singleton):
                expected, _ = decode_wav_bytes(other)
                self.assertEqual(len(expected), len(actual))
                self.assertLess(float(np.sqrt(((actual - expected) ** 2).mean())), 0.0001)

    @unittest.skipUnless(
        os.environ.get("SANO_WEIGHTS"),
        "set SANO_WEIGHTS to generate two clone references",
    )
    def test_cloning(self):
        from ..models.speech.tts.sanotts_amy import SanoTTSAmy

        references = SanoTTSAmy(Path(os.environ["SANO_WEIGHTS"]) / "amy-en-1p46m")(
            [
                "The rain in Spain falls mainly on the plain.",
                "Please wait a moment. We will be back very soon.",
            ],
            ["en", "en"],
        )
        self.compare_rows(
            MossTTSNano(Path(os.environ["MOSS_WEIGHTS"]), max_cache_entries=0),
            references,
        )

    def test_presets(self):
        self.compare_rows(MossTTSNanoVoices(Path(os.environ["MOSS_WEIGHTS"])), ["Ava", "Adam"])
