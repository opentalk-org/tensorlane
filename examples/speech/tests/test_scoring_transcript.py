"""The transcript node against transformers' own Parakeet TDT generation, on a small random model."""

import importlib.util
import math
import tempfile
import unittest
from pathlib import Path

import numpy as np

HAVE = all(importlib.util.find_spec(name) for name in ("torch", "transformers", "librosa", "soundfile"))


def speech(seconds, seed, rate=16000):
    """Noise with a slow envelope, so that a random model's tokens change along it."""
    time = np.arange(int(rate * seconds)) / rate
    noise = np.random.default_rng(seed).standard_normal(len(time))
    return (0.2 * noise * (1 + np.sin(2 * np.pi * (0.7 + seed % 3) * time))).astype(np.float32), rate


def small_model():
    """A Parakeet TDT of two encoder layers with random weights, and a processor of 20 word pieces."""
    import torch
    from tokenizers import Tokenizer, decoders, models
    from transformers import (
        ParakeetEncoderConfig,
        ParakeetFeatureExtractor,
        ParakeetForTDT,
        ParakeetProcessor,
        ParakeetTDTConfig,
        ParakeetTokenizer,
    )

    pieces = ["<unk>", "<|endoftext|>", "<pad>"]
    pieces += [prefix + piece for piece in ("a", "b", "c", "d", "e", ".", ",", "é") for prefix in ("▁", "")]
    blank = len(pieces)
    backend = Tokenizer(
        models.WordLevel({piece: i for i, piece in enumerate([*pieces, "<blank>"])}, unk_token="<unk>")
    )
    backend.decoder = decoders.Metaspace()
    tokenizer = ParakeetTokenizer(tokenizer_object=backend, pad_token="<pad>", unk_token="<unk>")
    tokenizer.add_special_tokens({"additional_special_tokens": ["<blank>", "<|endoftext|>"]})
    encoder = ParakeetEncoderConfig(
        hidden_size=32,
        num_hidden_layers=2,
        num_attention_heads=4,
        intermediate_size=64,
        subsampling_conv_channels=16,
    )
    config = ParakeetTDTConfig(
        vocab_size=blank + 1,
        decoder_hidden_size=24,
        encoder_config=encoder,
        pad_token_id=2,
        blank_token_id=blank,
    )
    torch.manual_seed(5)
    model = ParakeetForTDT(config).eval()
    # Default weights predict one piece for ever. These predict most pieces, blanks and every duration.
    torch.manual_seed(5)
    with torch.no_grad():
        for name, weight in model.named_parameters():
            if name.startswith(("decoder.", "joint.", "encoder_projector.")):
                weight.normal_(std=0.6)
        head = model.joint.head
        head.weight -= head.weight.mean(dim=1, keepdim=True)
        head.bias.zero_()
        head.bias[blank] = 6.0
        # The end-of-text piece would end a row in transformers' loop only; the real model never predicts it.
        head.bias[1] = -1e4
    # The pinned checkpoint's generation config.
    model.generation_config.decoder_start_token_id = blank
    model.generation_config.eos_token_id = 1
    model.generation_config.suppress_tokens = list(range(blank + 1, blank + 6))
    return model, ParakeetProcessor(ParakeetFeatureExtractor(), tokenizer, decoder_type="tdt")


@unittest.skipUnless(HAVE, "torch, transformers, librosa or soundfile not installed")
class TranscriptTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        import torch

        # Steps this small only slow down on more threads.
        threads = torch.get_num_threads()
        torch.set_num_threads(1)
        cls.addClassCleanup(torch.set_num_threads, threads)
        cls.model, cls.processor = small_model()

    def node(self, **limits):
        from library.scoring.transcript import Transcribe, TranscribeConfig

        node = Transcribe(TranscribeConfig(device="cpu", **limits))
        self.addCleanup(node.pool.shutdown)
        node.bind(self.model, self.processor)
        return node

    def reference(self, waves):
        """What the benchmark's `Transcribe` computes: the processor, `generate`, `processor.decode`."""
        import torch

        inputs = self.processor(waves, sampling_rate=16000, padding=True, return_tensors="pt")
        with torch.inference_mode():
            result = self.model.generate(**inputs, return_dict_in_generate=True, max_new_tokens=4096)
        texts, stamps = self.processor.decode(
            result.sequences, durations=result.durations, skip_special_tokens=True
        )
        return [
            (text, [(t["token"], t["start"], t["end"]) for t in pieces])
            for text, pieces in zip(texts, stamps, strict=True)
        ]

    def found(self, transcripts):
        self.assertEqual([t.status for t in transcripts], ["ok"] * len(transcripts), transcripts)
        return [(t.text, [(token.token, token.start, token.end) for token in t.tokens]) for t in transcripts]

    def test_features_equal_the_feature_extractor(self):
        import torch
        from library.scoring.transcript import log_mel

        waves = [speech(seconds, seed)[0] for seed, seconds in enumerate((1.0, 0.2, 2.31))]
        wanted = self.processor(waves, sampling_rate=16000, padding=True, return_tensors="pt")
        padded = np.zeros((3, max(map(len, waves))), np.float32)
        for row, wave in zip(padded, waves, strict=True):
            row[: len(wave)] = wave
        filters = self.processor.feature_extractor.mel_filters
        features, frames = log_mel(
            torch.from_numpy(padded), torch.tensor([len(wave) for wave in waves]), filters
        )
        self.assertEqual(frames.tolist(), wanted.attention_mask.sum(-1).tolist())
        self.assertLess(float((features - wanted.input_features).abs().max()), 1e-4)

    def test_text_and_timestamps_equal_generate_one_by_one(self):
        items = [speech(seconds, seed) for seed, seconds in enumerate((3.0, 0.2, 5.33, 1.0, 9.9, 0.5))]
        wanted = [self.reference([wave])[0] for wave, _ in items]
        self.assertGreater(len({token for _, tokens in wanted for token, _, _ in tokens}), 4)
        self.assertTrue(any(start == end for _, tokens in wanted for _, start, end in tokens))
        self.assertEqual(self.found(self.node()(items)), wanted)

    def test_batch_limits_and_neighbours_change_nothing(self):
        items = [speech(seconds, seed) for seed, seconds in enumerate((3.0, 0.2, 5.33, 1.0, 9.9, 0.5))]
        whole = self.found(self.node()(items))
        self.assertEqual(self.found(self.node(batch_s=90)(items[::-1]))[::-1], whole)
        self.assertEqual([self.found(self.node()([item]))[0] for item in items], whole)

    def test_batches_hold_at_most_the_padded_seconds(self):
        node = self.node(batch_s=100, window_s=90)
        windows = [(i, None, 0, 16000 * seconds) for i, seconds in enumerate((90, 40, 30, 30, 20, 5, 5, 1))]
        batches = list(node.batches(windows))
        self.assertEqual([len(batch) for batch in batches], [1, 2, 3, 2])
        for batch in batches:
            self.assertLessEqual(len(batch) * batch[0][3], 100 * 16000)

    def test_files_at_other_rates_read_like_the_resampled_waveform(self):
        import soundfile as sf
        from scipy.signal import resample_poly

        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        paths, waves = [], []
        for rate in (24000, 44100):
            samples, _ = speech(2.5, rate, rate)
            paths.append(Path(folder.name) / f"{rate}.wav")
            sf.write(paths[-1], samples, rate, subtype="FLOAT")
            factor = math.gcd(rate, 16000)
            waves.append(resample_poly(samples, 16000 // factor, rate // factor).astype(np.float32))
        self.assertEqual(self.found(self.node()(paths)), [self.reference([wave])[0] for wave in waves])

    def test_long_audio_is_joined_from_windows(self):
        node = self.node(window_s=4, overlap_s=1, batch_s=8)
        long, short = speech(11.5, 1), speech(2.0, 2)
        seen = []
        run = node.transcribed
        node.transcribed = lambda batch: (
            seen.append([(i, start, stop) for i, _, start, stop in batch]) or run(batch)
        )
        transcripts = self.found(node([long, short]))
        rate = 16000
        self.assertEqual(
            seen,
            [
                [(0, 0, 4 * rate), (0, 3 * rate, 7 * rate)],
                [(0, 6 * rate, 10 * rate), (0, 9 * rate, int(11.5 * rate))],
                [(1, 0, 2 * rate)],
            ],
        )
        self.assertEqual(transcripts[1], self.reference([short[0]])[0])
        starts = [start for _, start, _ in transcripts[0][1]]
        self.assertEqual(starts, sorted(starts))
        self.assertGreater(starts[-1], 9.5)
        self.assertLessEqual(max(end for _, _, end in transcripts[0][1]), 11.6)
        # Before the first overlap the long transcript is its first window's.
        first = self.reference([long[0][: 4 * rate]])[0][1]
        early = [token for token in first if token[1] < 3.0]
        self.assertEqual(transcripts[0][1][: len(early)], early)

    def test_windows_join_at_a_word_both_heard(self):
        from library.scoring.transcript import join

        word_start = np.array([False, True, True, True])
        left = np.array([[1, 0, 2, 0, 3, 0], [90, 92, 101, 103, 110, 112], [2, 2, 2, 2, 1, 1]])
        right = np.array([[0, 2, 0, 3, 0, 1], [100, 102, 104, 110, 113, 120], [1, 2, 2, 2, 2, 2]])
        joined = join(left, right, 100, 125, word_start)
        self.assertEqual(joined[0].tolist(), [1, 0, 2, 0, 3, 0, 1])
        self.assertEqual(joined[1].tolist(), [90, 92, 101, 103, 110, 113, 120])
        # Nothing in common: both cut at their first word start from the middle (112) on, so the left
        # window keeps the rest of its word at 110 and the right one starts with its word at 118.
        other = np.array([[1, 1], [104, 118], [2, 2]])
        self.assertEqual(
            join(left, other, 100, 125, word_start)[1].tolist(), [90, 92, 101, 103, 110, 112, 118]
        )
        empty = np.zeros((3, 0), np.int64)
        self.assertEqual(join(left, empty, 100, 125, word_start)[1].tolist(), [90, 92, 101, 103, 110, 112])

    def test_a_failed_item_fails_alone(self):
        good = speech(1.5, 3)
        broken = np.full(8000, np.nan, np.float32)
        items = [
            good,
            "/nonexistent/take.wav",
            (broken, 16000),
            (np.zeros((2, 800), np.float32), 16000),
            good,
        ]
        items += [(np.zeros(0, np.float32), 16000), (np.zeros(100, np.float32), 16000)]
        transcripts = self.node()(items)
        self.assertEqual(
            [t.status for t in transcripts], ["ok", "error", "error", "error", "ok", "error", "ok"]
        )
        self.assertIn("nonfinite", transcripts[2].error)
        self.assertEqual(self.found([transcripts[0], transcripts[4]]), [self.reference([good[0]])[0]] * 2)
        # 6 ms of audio is less than one frame: nothing to hear.
        self.assertEqual((transcripts[6].text, transcripts[6].tokens), ("", []))

    def test_a_batch_that_fails_runs_again_in_halves(self):
        node = self.node()
        items = [speech(seconds, seed) for seed, seconds in enumerate((1.0, 1.2, 1.4, 1.6))]
        wanted = self.found(node(items))
        run = node.transcribed

        def scarce(batch):
            if len(batch) > 1:
                raise MemoryError("out of memory")
            if batch[0][0] == 2:
                raise RuntimeError("still out of memory")
            return run(batch)

        node.transcribed = scarce
        transcripts = node(items)
        self.assertEqual([t.status for t in transcripts], ["ok", "ok", "error", "ok"])
        self.assertIn("still out of memory", transcripts[2].error)
        self.assertEqual(self.found(transcripts[:2] + transcripts[3:]), wanted[:2] + wanted[3:])

    def test_limits_that_cannot_work_are_refused(self):
        from library.scoring.transcript import Transcribe, TranscribeConfig

        for limits in (dict(window_s=20, overlap_s=10), dict(overlap_s=0), dict(batch_s=30)):
            with self.assertRaises(ValueError):
                Transcribe(TranscribeConfig(device="cpu", **limits))


if __name__ == "__main__":
    unittest.main()
