import os
import sys
import unittest
from types import ModuleType, SimpleNamespace
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import indextts
from examples.speech.models.indextts import batch_indextts, index_model, synthesize_indextts

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"temperature": 0.6}}


class Tokenizer:
    """A text is split at its bars, and a token's id is its number."""

    def tokenize(self, text):
        return text.split()

    def split_segments(self, tokens, most):
        assert most == 120
        segments = [[]]
        for token in tokens:
            if token == "|":
                segments.append([])
            else:
                segments[-1].append(token)
        return segments

    def convert_tokens_to_ids(self, tokens):
        return [int(token) for token in tokens]


class Model:
    device = "cpu"
    dtype = None
    tokenizer = Tokenizer()

    def insert_interval_silence(self, parts, sampling_rate):
        assert sampling_rate == 22050
        return [part for pair in zip(parts, [torch.zeros(1, 1)] * len(parts), strict=True) for part in pair][
            :-1
        ]


def voice(model, path):
    if path != "/ref.wav":
        raise FileNotFoundError(path)
    return "voice"


def codes(model, voices, tokens, seeds, **settings):
    """A segment's codes are its tokens; one that starts with 99 reaches the cap."""
    codes.calls.append(dict(tokens=tokens, seeds=seeds, voices=voices, **settings))
    return [None if row[0] == 99 else torch.tensor(row) for row in tokens]


def audio(model, voice, tokens, row, seed):
    """One sample per code, the seed at a quarter of full scale; a segment of 7 fails."""
    if tokens == [7]:
        raise ValueError("no audio")
    return torch.full((1, len(row)), 8192.0 * (seed - 42))


class Config(dict):
    __getattr__, __setattr__ = dict.__getitem__, dict.__setitem__


class IndexTTSTests(unittest.TestCase):
    def request(self, text, seed=43, reference="/ref.wav"):
        voice = Voice(reference_audio=reference, reference_text="Original.")
        return SynthesisRequest(text, "en", voice, seed, "test")

    def requests(self, count):
        return [self.request("1", 43 + i) for i in range(count)]

    def run_batch(self, requests, spec=SPEC):
        codes.calls = []
        with (
            patch.object(indextts, "load_indextts", return_value=Model()) as load,
            patch.object(indextts, "_voice", voice),
            patch.object(indextts, "_codes", codes),
            patch.object(indextts, "_audio", audio),
        ):
            return batch_indextts(spec, requests), load

    def test_segments_decode_together_and_a_take_joins_its_own(self):
        requests = [
            self.request("1 2 3 | 4 5", seed=43),
            self.request("6", seed=44),
            self.request("8 | 99 1 1 1", seed=45),
            self.request("7", seed=46),
            self.request("1", reference="/missing.wav"),
        ]
        with patch.object(indextts, "ROWS", 3):
            (joined, single, capped, failed, missing), load = self.run_batch(requests)
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        # The segments are sorted by length and decode 3 at a time, each with its take's seed.
        first, second = codes.calls
        self.assertEqual((first["tokens"], first["seeds"]), ([[6], [8], [7]], [44, 45, 46]))
        self.assertEqual(
            (second["tokens"], second["seeds"]), ([[4, 5], [1, 2, 3], [99, 1, 1, 1]], [43, 43, 45])
        )
        self.assertEqual(first["voices"], ["voice"] * 3)
        self.assertEqual((first["temperature"], first["top_k"], first["max_mel_tokens"]), (0.6, 30, 1500))
        self.assertEqual((first["num_beams"], first["repetition_penalty"], first["top_p"]), (3, 10.0, 0.8))
        # 3 samples, the silence between segments, 2 samples.
        self.assertEqual((joined.sample_rate, joined.samples.dtype), (22050, np.float32))
        self.assertEqual(joined.samples.tolist(), [0.25] * 3 + [0.0] + [0.25] * 2)
        self.assertEqual(single.samples.tolist(), [0.5])
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertEqual(str(failed), "no audio")
        self.assertIsInstance(missing, FileNotFoundError)

    def test_a_device_failure_is_raised_and_another_is_the_groups(self):
        def broken(model, voices, tokens, seeds, **settings):
            raise RuntimeError("CUDA error: device-side assert" if len(tokens) == 1 else "no memory")

        with (
            patch.object(indextts, "load_indextts", return_value=Model()),
            patch.object(indextts, "_voice", voice),
            patch.object(indextts, "_codes", broken),
        ):
            failures = batch_indextts(SPEC, self.requests(2))
            self.assertEqual([str(failure) for failure in failures], ["no memory"] * 2)
            with self.assertRaisesRegex(RuntimeError, "CUDA error"):
                batch_indextts(SPEC, self.requests(1))

    def test_each_segment_samples_its_beams_from_its_seed(self):
        search = ModuleType("indextts.gpt.transformers_generation_utils")
        search.torch = torch
        package = ModuleType("indextts.gpt")
        package.transformers_generation_utils = search
        modules = {"indextts": ModuleType("indextts"), "indextts.gpt": package, search.__name__: search}
        patcher = patch.dict(sys.modules, modules)
        patcher.start()
        self.addCleanup(patcher.stop)
        model = Model()
        model.gpt = Gpt()
        voices = [
            SimpleNamespace(conditioning=torch.ones(1, 2, 1), vector=torch.full((1, 1), float(row)))
            for row in range(2)
        ]
        long, capped = indextts._codes(
            model, voices, [[5, 6, 7], [8]], [43, 44], max_mel_tokens=4, num_beams=3
        )
        decoder = model.gpt.inference_model
        # The shorter text is padded with the stop token; the latents are the voice's, then the two speeds.
        self.assertEqual(decoder.texts.tolist(), [[5, 6, 7], [8, 1, 1]])
        self.assertEqual(decoder.latents[:, :, 0].tolist(), [[1.0, 1.0, 11.0, 10.0], [2.0, 2.0, 11.0, 10.0]])
        self.assertEqual((decoder.settings["max_length"], decoder.settings["num_beams"]), (9, 3))
        self.assertEqual((decoder.settings["do_sample"], decoder.settings["length_penalty"]), (True, 0.0))
        # The search's draw gives each row the candidates of its own generator.
        for row, seed in enumerate((43, 44)):
            drawn = torch.multinomial(
                decoder.probabilities[row], 2, generator=torch.Generator().manual_seed(seed)
            )
            self.assertEqual(decoder.drawn[row].tolist(), drawn.tolist())
        (tidy,) = decoder.settings["logits_processor"]
        self.assertEqual(tidy(torch.zeros(1, 32), "scores"), "scores")
        self.assertEqual(long.tolist(), [3, 4])
        self.assertIsNone(capped)
        self.assertIs(sys.modules["indextts.gpt.transformers_generation_utils"].torch, torch)

    def test_a_segments_audio_is_decoded_from_its_seed(self):
        model = Pipeline()
        voice_ = SimpleNamespace(
            conditioning="conditioning",
            emotion=torch.zeros(1, 2, 7),
            speaker=torch.zeros(1, 2, 5),
            vector="vector",
            prompt=torch.zeros(1, 2, 2),
            mel=torch.zeros(1, 80, 2),
            style="style",
        )
        first = indextts._audio(model, voice_, [5, 6], torch.tensor([3, 4, 5]), 43)
        again = indextts._audio(model, voice_, [5, 6], torch.tensor([3, 4, 5]), 43)
        other = indextts._audio(model, voice_, [5, 6], torch.tensor([3, 4, 5]), 44)
        # 3 codes are 5 mel frames after the prompt's 2; the vocoder's samples are scaled to 16 bits and clipped.
        self.assertEqual(first.shape, (1, 5))
        self.assertEqual(first.tolist(), again.tolist())
        self.assertNotEqual(first.tolist(), other.tolist())
        self.assertLessEqual(float(first.abs().max()), 32767.0)
        self.assertEqual(model.forward["lengths"], ([2], [3], [5], [7]))
        self.assertEqual(model.decoded, dict(frames=2 + 5, steps=25, rate=0.7, style="style"))

    def test_a_checkpoint_replaces_the_gpt_weights_of_the_pinned_revision(self):
        saved = {}
        conf = SimpleNamespace(
            OmegaConf=SimpleNamespace(
                load=lambda path: Config(gpt_checkpoint="gpt.pth", source=path),
                save=lambda settings, path: saved.update(settings, path=path),
            )
        )
        hub = SimpleNamespace(snapshot_download=lambda model_id, revision: f"/hub/{model_id}/{revision}")
        runtime = lambda **settings: settings  # noqa: E731
        with patch.dict(sys.modules, {"omegaconf": conf, "huggingface_hub": hub}):
            published = index_model(runtime, "exact", "pinned", None, use_fp16=True)
            trained = index_model(runtime, "exact", "pinned", "/weights.pth", use_fp16=True)
        device = "cuda" if torch.cuda.is_available() else "cpu"
        self.assertEqual(
            published,
            dict(
                cfg_path="/hub/exact/pinned/config.yaml",
                model_dir="/hub/exact/pinned",
                device=device,
                use_cuda_kernel=False,
                use_fp16=True,
            ),
        )
        self.assertEqual((trained["cfg_path"], trained["model_dir"]), (saved["path"], "/hub/exact/pinned"))
        self.assertEqual(
            (saved["gpt_checkpoint"], saved["source"]), ("/weights.pth", "/hub/exact/pinned/config.yaml")
        )

    def test_the_checkpoint_reaches_the_loader(self):
        spec = {**SPEC, "checkpoint": {"project": "tts", "id": "step-1"}}
        with patch.object(indextts, "checkpoint_file", return_value="/weights.pth") as fetch:
            _, load = self.run_batch(self.requests(1), spec)
        self.assertEqual(fetch.call_args.args, (spec,))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/weights.pth"))

    def test_the_package_cannot_move_the_hub_cache(self):
        with patch.dict(os.environ, {"HF_HUB_CACHE": "/cache"}):
            with indextts.hub_cache_kept():
                os.environ["HF_HUB_CACHE"] = "./checkpoints/hf_cache"
            self.assertEqual(os.environ["HF_HUB_CACHE"], "/cache")
            del os.environ["HF_HUB_CACHE"]
            with indextts.hub_cache_kept():
                os.environ["HF_HUB_CACHE"] = "./checkpoints/hf_cache"
            self.assertNotIn("HF_HUB_CACHE", os.environ)

    def test_the_hub_client_reads_its_cache_before_the_package_loads(self):
        hub = {
            name: sys.modules.pop(name) for name in list(sys.modules) if name.startswith("huggingface_hub")
        }
        self.addCleanup(sys.modules.update, hub)
        with indextts.hub_cache_kept():
            self.assertIn("huggingface_hub.constants", sys.modules)

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(indextts, "batch_indextts", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_indextts(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_indextts.batch, batch_indextts)


class Decoder:
    """A search of one step over 6 candidates per row, which then returns fixed codes."""

    def __init__(self):
        self.calls = []
        self.probabilities = torch.tensor([[0.1, 0.2, 0.3, 0.2, 0.1, 0.1], [0.3, 0.1, 0.1, 0.1, 0.2, 0.2]])

    def store_mel_emb(self, embeds):
        self.embeds = embeds

    def generate(self, input_ids, **settings):
        self.settings = settings
        search = sys.modules["indextts.gpt.transformers_generation_utils"]
        assert search.torch.softmax is torch.softmax
        self.drawn = search.torch.multinomial(self.probabilities, num_samples=2)
        # After the 5 positions of the prompt: two codes and the stop token, and a row that never stops.
        return torch.tensor([[0, 0, 0, 0, 0, 3, 4, 8193, 8193], [0, 0, 0, 0, 0, 3, 3, 3, 3]])


class Gpt:
    stop_text_token, start_mel_token, stop_mel_token = 1, 8192, 8193

    def __init__(self):
        self.inference_model = Decoder()

    def speed_emb(self, speeds):
        return 10.0 + speeds[:, None].float()

    def prepare_gpt_inputs(self, latents, texts):
        self.inference_model.latents, self.inference_model.texts = latents, texts
        return torch.zeros(len(texts), 5, dtype=torch.long), "embeds", "mask"


class Pipeline:
    """The decoder after the GPT: 1.72 mel frames per code after the prompt's, noise for a
    mel, and a vocoder of one sample per frame."""

    device = "cpu"
    dtype = None

    def __init__(self):
        self.semantic_codec = SimpleNamespace(
            quantizer=SimpleNamespace(vq2emb=lambda codes: torch.zeros(1, 2, codes.shape[-1]))
        )
        self.s2mel = SimpleNamespace(
            models={
                "gpt_layer": lambda latent: latent,
                "length_regulator": lambda content, ylens, n_quantizers, f0: (
                    torch.zeros(1, int(ylens[0]), 2),
                ),
                "cfm": SimpleNamespace(inference=self.inference),
            }
        )
        self.bigvgan = lambda mel: mel[:, :1] * 2

    def gpt(
        self,
        conditioning,
        texts,
        text_lengths,
        codes,
        code_lengths,
        emotion,
        cond_mel_lengths,
        emo_cond_mel_lengths,
        emo_vec,
        use_speed,
    ):
        assert (conditioning, emo_vec, use_speed.tolist()) == ("conditioning", "vector", [0])
        lengths = (text_lengths, code_lengths, cond_mel_lengths, emo_cond_mel_lengths)
        self.forward = dict(lengths=tuple(length.tolist() for length in lengths))
        return torch.zeros(1, codes.shape[-1], 2)

    def inference(self, condition, lengths, mel, style, f0, steps, inference_cfg_rate):
        assert f0 is None and lengths.tolist() == [condition.shape[1]]
        self.decoded = dict(frames=condition.shape[1], steps=steps, rate=inference_cfg_rate, style=style)
        return torch.rand(1, 80, condition.shape[1])


if __name__ == "__main__":
    unittest.main()
