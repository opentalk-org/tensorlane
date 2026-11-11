import sys
import tempfile
import types
import unittest
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import outetts
from examples.speech.models.outetts import Steps, batch_outetts, synthesize_outetts

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"temperature": 0.3, "max_length": 4096}}
SAMPLING = dict(temperature=0.3, repetition_penalty=1.1, top_k=40, top_p=0.9, min_p=0.05)


class ModelOutput:
    def __init__(self, audio, rate):
        self.audio, self.sr = audio.repeat(1, 1, 2), 44100


PACKAGE = {
    "outetts": types.SimpleNamespace(),
    "outetts.utils.chunking": types.SimpleNamespace(chunk_text=lambda text: text.split("|") if text else []),
    "outetts.utils.preprocessing": types.SimpleNamespace(text_normalizations=str.strip),
    "outetts.version.playback": types.SimpleNamespace(ModelOutput=ModelOutput),
}


class Interface:
    """Prompts are the characters of the speaker and the chunk; a token under 100 is a code."""

    def __init__(self):
        self.created, self.presets, self.decoded = [], [], []
        self.model = types.SimpleNamespace(device=torch.device("cpu"), model="llm")
        self.prompt_processor = self
        self.tokenizer = types.SimpleNamespace(
            encode=lambda prompt, add_special_tokens: [ord(c) for c in prompt]
        )
        self.audio_codec = types.SimpleNamespace(sr=24000, decode=self.decode, load_audio=self.load_audio)
        self.audio_processor = types.SimpleNamespace(create_speaker_from_dict=self.create)
        self.seconds = 3

    def check_generation_max_length(self, max_length):
        if max_length > 8192:
            raise ValueError("Requested max_length exceeds the current max_seq_length")

    def load_default_speaker(self, name):
        self.presets.append(name)
        return {"text": f"<{name}>"}

    def load_audio(self, path):
        return torch.zeros(1, 1, self.seconds * 24000)

    def create(self, data):
        self.created.append(data)
        return {"text": "<cloned>"}

    def get_completion_prompt(self, chunk, speaker):
        if chunk == "bad":
            raise KeyError("no such word")
        text = speaker["text"]
        speaker["text"] = "written into"
        return text + chunk

    def extract_audio_from_tokens(self, tokens):
        codes = [token for token in tokens if token < 100]
        return [codes, codes]

    def decode(self, codes):
        self.decoded.append(codes.tolist())
        return torch.full((1, 1, codes.shape[-1]), 0.1)


class OuteTtsTests(unittest.TestCase):
    def setUp(self):
        outetts._speaker.cache_clear()

    def requests(self, texts, voice=None):
        return [
            SynthesisRequest(text, "pl", voice or Voice(), 43 + i, "test") for i, text in enumerate(texts)
        ]

    def run_batch(self, interface, requests, generate, spec=SPEC):
        with (
            patch.dict(sys.modules, PACKAGE),
            patch.object(outetts, "load_outetts", return_value=interface) as load,
            patch.object(outetts, "_generate", side_effect=generate),
        ):
            return batch_outetts(spec, requests), load

    def test_chunks_of_all_takes_generate_together_each_take_from_its_seed(self):
        interface, calls = Interface(), []

        def generate(llm, prompts, uniform, max_length, **sampling):
            calls.append((llm, prompts, uniform, max_length, sampling))
            # A chunk's tokens: its last character as a code, and one that is no code.
            return [None if prompt[-1] == ord("!") else [prompt[-1] - 60, 200] for prompt in prompts]

        texts = ["a|bcd|ef", "", "g", "long|!", "bad", "h"]
        (first, empty, one, capped, failed, last), load = self.run_batch(
            interface, self.requests(texts), generate
        )
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        ((llm, prompts, uniform, max_length, sampling),) = calls
        self.assertEqual((llm, max_length, sampling), ("llm", 4096, SAMPLING))
        # Shortest prompt first; the preset speaker is not written into.
        speaker = "<en-female-1-neutral>"
        self.assertEqual(
            ["".join(map(chr, prompt)) for prompt in prompts],
            [speaker + chunk for chunk in ("a", "g", "!", "h", "ef", "bcd", "long")],
        )
        expected = {
            seed: torch.rand(
                (chunks, 4096), dtype=torch.float64, generator=torch.Generator().manual_seed(seed)
            )
            for seed, chunks in ((43, 3), (45, 1), (46, 2), (48, 1))
        }
        for row, (seed, chunk) in enumerate([(43, 0), (45, 0), (46, 1), (48, 0), (43, 2), (43, 1), (46, 0)]):
            self.assertTrue(torch.equal(uniform[row], expected[seed][chunk]), row)
        # A take's chunks are decoded in the order of its text.
        codes = [ord(c) - 60 for c in "adf"]
        self.assertEqual(
            interface.decoded, [[[codes, codes]], [[[ord("g") - 60]] * 2], [[[ord("h") - 60]] * 2]]
        )
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (44100, np.float32, 6))
        self.assertIs(type(empty), RuntimeError)
        self.assertEqual(len(one.samples), 2)
        self.assertIs(type(capped), GenerationLimitError)
        self.assertIsInstance(failed, KeyError)
        self.assertEqual(len(last.samples), 2)

    def test_more_chunks_than_rows_run_in_groups_and_a_failed_group_fails_its_takes(self):
        interface, sizes = Interface(), []

        def generate(llm, prompts, uniform, max_length, **sampling):
            sizes.append((len(prompts), tuple(uniform.shape)))
            if len(sizes) == 2:
                raise ValueError("this group")
            return [[1]] * len(prompts)

        with patch.object(outetts, "ROWS", 2):
            (short, long), _ = self.run_batch(interface, self.requests(["a", "bb|ccc"]), generate)
        self.assertEqual(sizes, [(2, (2, 4096)), (1, (1, 4096))])
        self.assertEqual(len(short.samples), 2)
        self.assertIsInstance(long, ValueError)

    def test_a_failure_of_the_device_and_a_length_the_model_does_not_have_are_raised(self):
        def generate(llm, prompts, uniform, max_length, **sampling):
            raise RuntimeError("CUDA error: device-side assert triggered")

        with self.assertRaisesRegex(RuntimeError, "CUDA error"):
            self.run_batch(Interface(), self.requests(["a"]), generate)
        spec = {**SPEC, "inference": {"max_length": 9000}}
        with self.assertRaisesRegex(ValueError, "max_seq_length"):
            self.run_batch(Interface(), self.requests(["a"]), generate, spec)

    def test_a_reference_is_transcribed_once_by_whisper_with_word_times(self):
        interface, heard = Interface(), []

        def transcribe(path, word_timestamps):
            heard.append((path, word_timestamps))
            words = [
                {"word": " Dzień", "start": 0.5, "end": 0.9},
                {"word": " dobry.", "start": 0.9, "end": 1.4},
            ]
            return {"text": " Dzień dobry. ", "segments": [{"words": words[:1]}, {"words": words[1:]}]}

        def generate(llm, prompts, uniform, max_length, **sampling):
            return [[prompt[-1] - 60] for prompt in prompts]

        whisper = types.SimpleNamespace(transcribe=transcribe)
        with tempfile.NamedTemporaryFile() as recording:
            recording.write(b"RIFF")
            recording.flush()
            voice = Voice(reference_audio=recording.name, reference_text="Not used.")
            with patch.object(outetts, "_whisper", return_value=whisper):
                self.run_batch(interface, self.requests(["a|b", "c"], voice), generate)
                self.assertEqual(heard, [(recording.name, True)])
                words = [dict(word="Dzień", start=0.5, end=0.9), dict(word="dobry.", start=0.9, end=1.4)]
                self.assertEqual(
                    interface.created, [{"audio": {"bytes": b"RIFF"}, "text": "Dzień dobry.", "words": words}]
                )
                outetts._speaker.cache_clear()
                interface.seconds = 21
                (failed,), _ = self.run_batch(interface, self.requests(["a"], voice), generate)
        self.assertIsInstance(failed, ValueError)
        self.assertEqual(len(heard), 1)

    def test_whisper_keeps_its_weights_with_the_hub_files_and_reads_audio_without_ffmpeg(self):
        downloads = []

        def download(url, root, in_memory):
            downloads.append((url, root, in_memory))
            return f"{root}/large-v3-turbo.pt"

        whisper = types.SimpleNamespace(
            audio=types.SimpleNamespace(load_audio="runs ffmpeg"),
            _MODELS={"turbo": "https://turbo"},
            _download=download,
            load_model=lambda path: f"model of {path}",
        )
        librosa = types.SimpleNamespace(load=lambda path, sr, mono: (f"{path} at {sr}, mono {mono}", sr))
        hub = types.SimpleNamespace(constants=types.SimpleNamespace(HF_HOME="/hub"))
        self.addCleanup(outetts._whisper.cache_clear)
        outetts._whisper.cache_clear()
        with patch.dict(sys.modules, {"whisper": whisper, "librosa": librosa, "huggingface_hub": hub}):
            self.assertEqual(outetts._whisper(), "model of /hub/whisper/large-v3-turbo.pt")
        self.assertEqual(downloads, [("https://turbo", "/hub/whisper", False)])
        self.assertEqual(whisper.audio.load_audio("/ref.wav"), "/ref.wav at 16000, mono True")

    def test_no_reference_is_a_preset_voice_from_a_checkpoint(self):
        interface = Interface()
        spec = {**SPEC, "checkpoint": {"project": "tts", "id": "step-1"}}
        requests = self.requests(["a"]) + self.requests(["b"], Voice(parameters={"voice": "other"}))
        with patch.object(outetts, "checkpoint_file", return_value="/blob") as fetch:
            _, load = self.run_batch(
                interface, requests, lambda llm, prompts, *rest, **sampling: [[1], [1]], spec
            )
        self.assertEqual((fetch.call_args.args, load.call_args.args), ((spec,), ("exact", "pinned", "/blob")))
        self.assertEqual((interface.created, interface.presets), ([], ["en-female-1-neutral", "other"]))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(outetts, "batch_outetts", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_outetts(SPEC, self.requests(["a"])[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_outetts.batch, batch_outetts)


class StepsTests(unittest.TestCase):
    """The step against a small Llama with random weights."""

    @classmethod
    def setUpClass(cls):
        from transformers import LlamaConfig, LlamaForCausalLM

        torch.manual_seed(0)
        config = LlamaConfig(
            vocab_size=90,
            hidden_size=32,
            intermediate_size=64,
            num_hidden_layers=2,
            num_attention_heads=4,
            num_key_value_heads=2,
            head_dim=8,
            eos_token_id=7,
        )
        cls.llm = LlamaForCausalLM(config).eval()
        cls.prompts = [[3, 9, 4, 11, 5], [8, 2], [6, 12, 13]]

    def test_the_rows_of_a_batch_follow_the_model_each_from_its_own_prompt(self):
        with torch.inference_mode(), patch.object(outetts, "WINDOW", 8):
            steps = Steps(self.llm, self.prompts, torch.zeros(3, 40), 0.0, 1.0, 40, 0.9, 0.05)
            for _ in range(20):
                steps.step()
            for row, prompt in enumerate(self.prompts):
                ids = list(prompt)
                for _ in range(20):
                    ids.append(int(self.llm(torch.tensor([ids])).logits[0, -1].argmax()))
                self.assertEqual(steps.tokens[row, :20].tolist(), ids[len(prompt) :], row)
                self.assertEqual(bool(steps.ended[row]), 7 in ids[len(prompt) :])

    def test_a_row_ends_at_its_end_token_or_fails_at_the_length_limit(self):
        follows = []
        with torch.inference_mode():
            for prompt in self.prompts:
                ids = list(prompt)
                for _ in range(40):
                    ids.append(int(self.llm(torch.tensor([ids])).logits[0, -1].argmax()))
                follows.append(ids[len(prompt) :])
        end = follows[0][5]
        expected = [
            made[: made.index(end)] if end in made[: 30 - len(prompt)] else None
            for prompt, made in zip(self.prompts, follows, strict=True)
        ]
        self.assertEqual(len(expected[0]), follows[0].index(end))
        for drop in (1, 8):
            with (
                torch.inference_mode(),
                patch.object(self.llm.generation_config, "eos_token_id", end),
                patch.object(outetts, "DROP", drop),
                patch.object(outetts, "CHECK", 4),
            ):
                made = outetts._generate(
                    self.llm,
                    self.prompts,
                    torch.zeros(3, 30),
                    30,
                    temperature=0.0,
                    repetition_penalty=1.0,
                    top_k=40,
                    top_p=0.9,
                    min_p=0.05,
                )
            self.assertEqual(made, expected)

    def test_a_row_samples_as_generate_does_and_the_same_alone_or_in_a_batch(self):
        from transformers import (
            LogitsProcessorList,
            MinPLogitsWarper,
            TemperatureLogitsWarper,
            TopKLogitsWarper,
            TopPLogitsWarper,
        )

        sampling = dict(temperature=1.5, repetition_penalty=1.3, top_k=12, top_p=0.8, min_p=0.1)
        uniform = torch.rand((3, 40), dtype=torch.float64, generator=torch.Generator().manual_seed(1))
        warpers = LogitsProcessorList(
            [TemperatureLogitsWarper(1.5), TopKLogitsWarper(12), TopPLogitsWarper(0.8), MinPLogitsWarper(0.1)]
        )
        with torch.inference_mode():
            together = Steps(self.llm, self.prompts, uniform, **sampling)
            alone = Steps(self.llm, self.prompts[1:2], uniform[1:2], **sampling)
            for _ in range(30):
                together.step()
                alone.step()
            together.keep([False, True, False])
            for _ in range(10):
                together.step()
                alone.step()
            self.assertEqual(together.tokens[0, :40].tolist(), alone.tokens[0, :40].tolist())
            # The token drawn is where the row's draw falls in the distribution `generate` samples from.
            ids = list(self.prompts[1])
            for step, token in enumerate(alone.tokens[0, :40].tolist()):
                scores = self.llm(torch.tensor([ids])).logits[:, -1].clone()
                # The package's repetition penalty, over the last 64 tokens.
                for seen in set(ids[-64:]):
                    scores[0, seen] = scores[0, seen] * 1.3 if scores[0, seen] <= 0 else scores[0, seen] / 1.3
                probabilities = warpers(torch.tensor([ids]), scores)[0].softmax(-1).double()
                order = probabilities.argsort(descending=True)
                below = probabilities[order].cumsum(-1)
                at = order.tolist().index(token)
                self.assertGreater(float(probabilities[token]), 0)
                self.assertGreater(float(below[at]) + 1e-6, float(uniform[1, step]))
                self.assertLess(float(below[at] - probabilities[token]) - 1e-6, float(uniform[1, step]))
                ids.append(token)


if __name__ == "__main__":
    unittest.main()
