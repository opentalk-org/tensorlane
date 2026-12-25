"""CPU checks for active speech batches and masked convolution boundaries."""

import inspect
import json
import unittest
from importlib import import_module
from pathlib import Path
from types import SimpleNamespace

from ..models.audio.wav import encode_wav_bytes
from ..models.speech.tts.cloning.chatterbox_audio import _watermark_spectra
from ..models.speech.tts.codec.dia import Dia
from ..models.speech.tts.codec.echo import LATENT, SAMPLE_RATE, Echo
from ..models.speech.tts.codec.fish_15 import Fish15
from ..models.speech.tts.codec.fish_s2 import FishS2
from ..models.speech.tts.multimodal.audio8 import Audio8
from ..models.speech.tts.multimodal.audio8_fast import Audio8Fast
from ..models.speech.tts.multimodal.audio8_realistic import Audio8Realistic
from ..models.speech.tts.multimodal.lfm3_audio import LFM3Audio, _synthesize_frames

try:
    import torch
except ImportError:
    torch = None


class InputContracts(unittest.TestCase):
    def test_capabilities_match_implementations(self):
        root = Path(__file__).parents[1]
        rows = [json.loads(line) for line in (root / "data/providers.jsonl").read_text().splitlines()]
        caps = {row["provider"]: row for row in rows}
        inputs = {}
        for file in (root / "models/speech/tts").rglob("*.py"):
            if file.stem.startswith("_"):
                continue
            module = import_module(".." + ".".join(file.relative_to(root).with_suffix("").parts), __package__)
            for name, cls in inspect.getmembers(module, inspect.isclass):
                if cls.__module__ != module.__name__ or name.startswith("_") or "__call__" not in vars(cls):
                    continue
                args = list(inspect.signature(cls.__call__).parameters)[1:]
                if "text" in args and "weights" not in args:
                    self.assertNotIn(file.stem, inputs)
                    inputs[file.stem] = args
        # The two checkpoints share a single VITS architecture and input contract.
        inputs["inflect_micro"] = inputs["inflect_nano"] = inputs.pop("inflect")
        self.assertEqual(inputs.keys(), caps.keys())
        for name, args in inputs.items():
            with self.subTest(provider=name):
                self.assertEqual(caps[name]["cloning"], "reference_audio" in args)
                if caps[name]["needs_voice"] or caps[name]["accepts_voice"]:
                    self.assertIn("voice_id", args)
                if caps[name]["needs_text"]:
                    self.assertIn("reference_text", args)

    def test_invalid_clone_cannot_silently_change_voices(self):
        for provider in [Audio8, Audio8Fast, Audio8Realistic, Dia, Fish15, FishS2]:
            engine = provider(Path("."))
            for audio, transcript in [
                (b"audio", None),
                (b"audio", "  "),
                (None, "hello"),
                (b"", ""),
            ]:
                with self.subTest(provider=provider.__name__, transcript=transcript):
                    options = {"language": ["en", "en"]} if provider is Dia else {}
                    with self.assertRaisesRegex(ValueError, "reference_text at row 1"):
                        engine(
                            text=["hello", "world"],
                            reference_audio=[None, audio],
                            reference_text=[None, transcript],
                            seed=[1, 2],
                            **options,
                        )


@unittest.skipIf(torch is None, "requires CPU torch")
class BatchedSpeech(unittest.TestCase):
    def test_echo_batches_distinct_refs_and_restores_cached_rows(self):
        windows, batches = [], []

        class Encoder:
            dtype = torch.float32

            def encode_zq(self, audio):
                windows.append(len(audio))
                return audio.unfold(-1, LATENT, LATENT).mean(-1)

            def get_kv_cache_speaker(self, batch):
                batches.append(batch.shape[:2])
                x = batch[:, ::4].unsqueeze(2)
                return [(x, -x)]

        engine = Echo(Path("."))
        engine._model = engine._autoencoder = Encoder()
        engine._dtype, engine._device = torch.float32, torch.device("cpu")
        engine._pca = SimpleNamespace(
            pca_mean=torch.zeros(1), pca_components=torch.ones(1, 1), latent_scale=1
        )
        a = encode_wav_bytes(torch.full((LATENT * 8,), 0.125), SAMPLE_RATE)
        b = encode_wav_bytes(torch.full((LATENT * 5,), 0.25), SAMPLE_RATE)
        kv, mask = engine._prepare_speaker_kv_batch([a, b, a, None])
        self.assertEqual(mask.sum(1).tolist(), [8, 4, 8, 0])
        self.assertEqual(
            kv[0][0][:, :, 0, 0].tolist(),
            [[0.125, 0.125], [0.25, 0], [0.125, 0.125], [0, 0]],
        )
        reordered, _ = engine._prepare_speaker_kv_batch([b, a])
        torch.testing.assert_close(reordered[0][1], kv[0][1][[1, 0]])
        self.assertEqual(windows, [2])
        self.assertEqual(batches, [(2, 8)])

    def test_watermark_layers_share_a_batch_and_ignore_padding(self):
        from torch import nn

        def magmask(batch):
            energy = batch.sum(1)
            return (energy > energy.amax(1, keepdim=True) * 0.05).float()

        with torch.random.fork_rng(devices=[]):
            torch.manual_seed(31)
            layers = nn.Sequential(
                nn.Conv1d(3, 5, 3, padding=1),
                nn.LeakyReLU(),
                nn.Conv1d(5, 3, 5, padding=2),
            )
            spectra = [torch.rand(6, n) for n in (12, 4, 9)]
        spectra[1][:, 1] = 0
        calls = []
        handle = layers[-1].register_forward_pre_hook(lambda module, args: calls.append(args[0].shape))
        actual = _watermark_spectra(SimpleNamespace(layers=layers, subband=3), spectra, magmask)
        handle.remove()
        self.assertEqual(calls, [(3, 5, 12)])
        for spectrum, marked in zip(spectra, actual, strict=True):
            expected = spectrum.clone()
            expected[:3] += layers(spectrum[:3]) * magmask(spectrum[None])
            torch.testing.assert_close(marked, expected)

    def test_liquid_codec_window_envelope_is_per_row(self):
        config = SimpleNamespace(n_fft=16, hop_length=4, window=torch.hann_window(16))
        lengths = torch.tensor([3, 11, 6])
        spectrum = torch.randn(3, 9, 11, dtype=torch.complex64, generator=torch.Generator().manual_seed(7))
        audio = _synthesize_frames(spectrum, lengths, config)
        for i, size in enumerate(lengths.tolist()):
            signal = torch.zeros(size * 4 + 12)
            energy = torch.zeros_like(signal)
            for t, frame in enumerate(torch.fft.irfft(spectrum[i, :, :size].T)):
                span = slice(t * 4, t * 4 + 16)
                signal[span] += config.window * frame
                energy[span] += config.window.square()
            torch.testing.assert_close(audio[i, : size * 4], signal[6:-6] / energy[6:-6])

    def test_lfm3_all_active_rows_share_each_depth_round(self):
        class Core:
            def __init__(self):
                self.depth_widths, self.embed_widths = [], []

            def __call__(self, input_ids, **kwargs):
                return self.state(input_ids[:, -2].float())

            @staticmethod
            def state(remaining):
                return SimpleNamespace(
                    last_hidden_state=remaining[:, None, None],
                    past_key_values=remaining,
                )

            def language_model(self, past_key_values, **kwargs):
                return self.state(past_key_values - 1)

            def get_audio_out_embeds(self, frame):
                self.embed_widths.append(len(frame))
                return frame[:, :1].float()

            def depth_decoder(self, hidden, codes, masked):
                self.depth_widths.append(len(hidden))
                logits = hidden.new_zeros(len(hidden), 4, 5)
                logits[:, :, 4] = torch.where(hidden <= 0, 1000, -1000)
                return logits

        core = Core()
        engine = LFM3Audio(Path("."), max_new_tokens=8)
        config = SimpleNamespace(
            num_codebooks=4,
            maskgit_schedule=[2, 2],
            audio_eos_code=4,
            audio_start_token_id=9,
        )
        engine.model = SimpleNamespace(config=config, model=core)
        ids = torch.tensor([[0, 0, 2, 9], [1, 2, 4, 9], [0, 1, 1, 9]])
        options = {"input_ids": ids, "attention_mask": ids.ne(0).long()}
        codes, lengths = engine._generate(options, [11, 13, 17])
        self.assertEqual(lengths.tolist(), [2, 4, 1])
        self.assertEqual(core.depth_widths, [3, 3, 3, 3, 2, 2, 1, 1, 1, 1])
        self.assertEqual(core.embed_widths, [3, 2, 1, 1])
        for i, seed in enumerate([11, 13, 17]):
            single, _ = engine._generate({k: v[i : i + 1] for k, v in options.items()}, [seed])
            torch.testing.assert_close(codes[i, :, : lengths[i]], single[0])
