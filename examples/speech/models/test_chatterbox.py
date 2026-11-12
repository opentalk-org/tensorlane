import sys
import unittest
from dataclasses import dataclass
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import numpy as np
import torch
from transformers import LlamaConfig, LlamaModel
from transformers.generation.logits_process import (
    MinPLogitsWarper,
    RepetitionPenaltyLogitsProcessor,
    TopPLogitsWarper,
)

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import chatterbox
from examples.speech.models.chatterbox import batch_chatterbox, synthesize_chatterbox

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"temperature": 0.6}}
WIDTH, CAP = 32, 30
SPREAD = 0.5
# Speech tokens: ten codes, then the start and the stop.
START, STOP = 10, 11


class Positions(torch.nn.Module):
    def __init__(self):
        super().__init__()
        self.emb = torch.nn.Embedding(CAP + 1, WIDTH)

    def get_fixed_embedding(self, at):
        return self.emb(torch.atleast_2d(torch.as_tensor(at)))


class T3(torch.nn.Module):
    """T3 on a small Llama with random weights. `stop` is added to the logit that ends a take."""

    hp = SimpleNamespace(
        start_speech_token=START, stop_speech_token=STOP, start_text_token=8, stop_text_token=9
    )

    def __init__(self, stop):
        super().__init__()
        torch.manual_seed(0)
        config = LlamaConfig(
            vocab_size=8,
            hidden_size=WIDTH,
            intermediate_size=64,
            num_hidden_layers=2,
            num_attention_heads=4,
            num_key_value_heads=4,
            head_dim=8,
        )
        self.tfmr = LlamaModel(config).eval()
        self.text_emb, self.speech_emb = torch.nn.Embedding(10, WIDTH), torch.nn.Embedding(12, WIDTH)
        self.speech_pos_emb, self.speech_head = Positions(), torch.nn.Linear(WIDTH, 12)
        for parameter in self.parameters():
            torch.nn.init.normal_(parameter, std=0.3)
        with torch.no_grad():
            self.speech_head.weight *= SPREAD
            self.speech_head.bias[:] = 0.0
            self.speech_head.bias[STOP] = stop

    def prepare_input_embeds(self, *, t3_cond, text_tokens, speech_tokens, cfg_weight):
        assert speech_tokens.tolist() == [[START], [START]] and text_tokens.dtype == torch.long
        assert text_tokens[:, 0].tolist() == [8, 8] and text_tokens[:, -1].tolist() == [9, 9]
        text = self.text_emb(text_tokens)
        if cfg_weight > 0:
            text[1].zero_()
        speech = self.speech_emb(speech_tokens) + self.speech_pos_emb.get_fixed_embedding(0)
        return torch.cat([t3_cond.speaker_emb.expand(2, 1, WIDTH), text, speech], dim=1), 1

    def alone(self, prompt, seed, temperature=0.6, cfg_weight=0.5, repetition_penalty=1.2, min_p=0.05):
        """`T3.inference` for one prompt, reading the whole sequence at every token: its
        tokens with the stop token, or None at the cap."""
        uniform = torch.rand(CAP, generator=torch.Generator().manual_seed(seed)).double()
        penalty = RepetitionPenaltyLogitsProcessor(penalty=repetition_penalty)
        least, nucleus = MinPLogitsWarper(min_p=min_p), TopPLogitsWarper(top_p=1.0)
        history = torch.tensor([[START]])
        for step in range(CAP):
            logits = self.speech_head(self.tfmr(inputs_embeds=prompt).last_hidden_state[:, -1])
            logits = logits[:1] + cfg_weight * (logits[:1] - logits[1:])
            logits = penalty(history, logits) / temperature
            cumulative = torch.softmax(nucleus(history, least(history, logits)), dim=-1).double().cumsum(-1)
            token = torch.searchsorted(cumulative, uniform[step] * cumulative[:, -1:], right=True)
            history = torch.cat([history, token], dim=1)
            if int(token) == STOP:
                return history[0, 1:].tolist()
            embedding = self.speech_emb(token) + self.speech_pos_emb.get_fixed_embedding(step + 1)
            prompt = torch.cat([prompt, embedding.expand(2, -1, -1)], dim=1)
        return None


@dataclass
class Conditionals:
    t3: SimpleNamespace
    gen: str


def voice_of(path, exaggeration=0.5):
    voice = torch.randn(WIDTH, generator=torch.Generator().manual_seed(len(path)))
    t3 = SimpleNamespace(
        speaker_emb=voice, cond_prompt_speech_tokens=None, emotion_adv=torch.full((1, 1, 1), exaggeration)
    )
    return Conditionals(t3, f"voice of {path}")


class Model:
    """The decoder returns 4 samples per speech token and fails on the voice of /broken.wav."""

    sr = 1000
    device = "cpu"

    def __init__(self, stop=-0.5):
        self.t3, self.encoded, self.decoded = T3(stop), [], []
        self.conds = voice_of("built-in")
        self.s3gen = SimpleNamespace(inference=self.inference)
        self.watermarker = SimpleNamespace(apply_watermark=lambda wav, sample_rate: wav)
        self.tokenizer = SimpleNamespace(text_to_tokens=self.text_to_tokens)

    def text_to_tokens(self, text, language_id):
        self.language = language_id
        return torch.IntTensor([[ord(letter) % 8 for letter in text]])

    def prepare_conditionals(self, path, exaggeration):
        self.encoded.append((path, exaggeration))
        self.conds = voice_of(path, exaggeration)

    def inference(self, speech_tokens, ref_dict):
        self.decoded.append(dict(tokens=speech_tokens.tolist(), voice=ref_dict, draw=torch.rand(1).item()))
        if ref_dict == "voice of /broken.wav":
            raise RuntimeError("CUDA error: device-side assert triggered")
        if ref_dict == "voice of /odd.wav":
            raise ValueError("no audio")
        return torch.full((1, 4 * len(speech_tokens)), 0.1), None

    def expected(self, text, seed, reference="/ref.wav"):
        """The tokens of a take decoded alone, without those the decoder does not take, or None at the cap."""
        voice = self.conds if reference is None else voice_of(reference)
        tokens = self.t3.alone(chatterbox._prompt(self, voice, text, "pl", 0.5), seed)
        return tokens and [token for token in tokens if token < START]


def request(text, seed, reference="/ref.wav", language="pl"):
    return SynthesisRequest(
        text, language, Voice(reference_audio=reference, reference_text="Original."), seed, "test"
    )


def drop_invalid_tokens(tokens):
    return tokens[tokens < START]


class ChatterboxTests(unittest.TestCase):
    def setUp(self):
        self.model = Model()
        self.addCleanup(chatterbox.conditionals.cache_clear)
        modules = {
            "chatterbox": MagicMock(),
            "chatterbox.mtl_tts": SimpleNamespace(
                punc_norm=lambda text: text, SUPPORTED_LANGUAGES={"pl": "Polish"}
            ),
            "chatterbox.models": MagicMock(),
            "chatterbox.models.s3gen": SimpleNamespace(S3GEN_SR=100),
            "chatterbox.models.s3tokenizer": SimpleNamespace(
                S3_TOKEN_RATE=25, drop_invalid_tokens=drop_invalid_tokens
            ),
            "chatterbox.models.t3.modules.cond_enc": SimpleNamespace(
                T3Cond=lambda **parts: SimpleNamespace(to=lambda device: SimpleNamespace(**parts))
            ),
        }
        patches = [
            patch.dict(sys.modules, modules),
            patch.object(chatterbox, "load_chatterbox", return_value=(self.model, self.model.conds)),
            patch.object(chatterbox, "TOKEN_CAP", CAP),
        ]
        for started in patches:
            started.start()
            self.addCleanup(started.stop)
        gradients = torch.no_grad()
        gradients.__enter__()
        self.addCleanup(gradients.__exit__, None, None, None)

    def assert_as_alone(self, takes, outputs):
        """Each take, (text, seed, reference), is the one decoded alone, the decoder drawing
        from the take's seed; returns their lengths, None at the cap."""
        decoded = {(tuple(call["tokens"]), call["voice"], call["draw"]) for call in self.model.decoded}
        lengths = []
        for (text, seed, reference), audio in zip(takes, outputs, strict=True):
            tokens = self.model.expected(text, seed, reference)
            lengths.append(None if tokens is None else len(tokens))
            if tokens is None:
                self.assertIsInstance(audio, GenerationLimitError)
                continue
            if not tokens:
                self.assertIs(type(audio), RuntimeError)
                continue
            # 4 samples per speech token, without the last one's.
            self.assertEqual((audio.sample_rate, audio.samples.dtype), (1000, np.float32))
            self.assertEqual(len(audio.samples), 4 * max(1, len(tokens) - 1), text)
            torch.manual_seed(seed)
            self.assertIn(
                (tuple(tokens), f"voice of {reference or 'built-in'}", torch.rand(1).item()), decoded
            )
        return lengths

    def takes(self, count=10):
        takes = [("One.", 43, "/a"), ("A longer text here.", 44, "/ref.wav"), ("Mid one.", 45, None)]
        return (takes + [(f"Text {at}." + "." * at, 50 + at, "/ref.wav") for at in range(count)])[:count]

    def test_takes_decode_together_each_as_alone(self):
        takes = self.takes()
        outputs = batch_chatterbox(SPEC, [request(*take) for take in takes])
        self.assertEqual(chatterbox.load_chatterbox.call_args.args, ("exact", "pinned", None))
        lengths = self.assert_as_alone(takes, outputs)
        self.assertIn(None, lengths)
        self.assertGreater(len(set(lengths)), 4)
        # A recording is encoded once.
        self.assertEqual(sorted(self.model.encoded), [("/a", 0.5), ("/ref.wav", 0.5)])

    def test_a_cache_that_grows_leaves_the_ended_takes_behind(self):
        takes = self.takes()
        with (
            patch.object(chatterbox, "WINDOW", 4),
            patch.object(chatterbox, "POSITIONS", 16 * 40),
            patch.object(chatterbox, "CHECK", 3),
            patch.object(chatterbox.Steps, "keep", autospec=True, side_effect=chatterbox.Steps.keep) as keep,
        ):
            outputs = batch_chatterbox(SPEC, [request(*take) for take in takes])
        self.assert_as_alone(takes, outputs)
        self.assertGreater(keep.call_count, 2)

    def test_takes_decode_in_groups_whose_cache_fits(self):
        def sizes(*positions):
            return [len(group) for group in chatterbox._groups(range(len(positions)), positions)]

        # 16 takes of up to 511 positions; of 767, 10; of 1023, 8; of 1535, 5.
        self.assertEqual(sizes(*[300] * 20), [16, 4])
        self.assertEqual(sizes(*[600] * 20), [10, 10])
        self.assertEqual(sizes(*[300] * 12, *[1000] * 9), [12, 8, 1])
        self.assertEqual(sizes(*[1500] * 11), [5, 5, 1])
        self.assertEqual(sizes(9000, 9000), [1, 1])
        takes = self.takes(7)
        with (
            patch.object(chatterbox, "ROWS", 3),
            patch.object(chatterbox, "_speech_tokens", wraps=chatterbox._speech_tokens) as decode,
        ):
            outputs = batch_chatterbox(SPEC, [request(*take) for take in takes])
        self.assertEqual([len(call.args[1]) for call in decode.call_args_list], [3, 3, 1])
        self.assert_as_alone(takes, outputs)

    def test_a_take_that_does_not_end_fails_at_the_cap(self):
        self.model.t3 = T3(stop=-1e9)
        capped, also = batch_chatterbox(SPEC, [request("One.", 43), request("Two.", 44)])
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIsInstance(also, GenerationLimitError)

    def test_a_voice_a_language_and_a_decoder_that_fail_do_not_stop_the_others(self):
        requests = [
            request("Text 2...", 52),
            request("Other language.", 45, language="xx"),
            request("Text 2...", 52, "/odd.wav"),
            SynthesisRequest("Text 2...", "PL", Voice(), 52, "test"),
        ]
        first, language, odd, built_in = batch_chatterbox(SPEC, requests)
        self.assert_as_alone([("Text 2...", 52, "/ref.wav"), ("Text 2...", 52, None)], [first, built_in])
        self.assertIsInstance(language, ValueError)
        self.assertIsInstance(odd, ValueError)
        self.assertEqual(self.model.language, "pl")

    def test_the_built_in_voice_takes_the_exaggeration(self):
        spec = {**SPEC, "inference": {"temperature": 0.6, "exaggeration": 0.75}}
        with patch.object(chatterbox, "_prompt", wraps=chatterbox._prompt) as prompt:
            batch_chatterbox(spec, [SynthesisRequest("Text 2...", "pl", Voice(), 52, "test")])
        voice = prompt.call_args.args[1]
        self.assertEqual((float(voice.t3.emotion_adv[0, 0, 0]), voice.gen), (0.75, "voice of built-in"))
        self.assertIs(voice.t3.speaker_emb, self.model.conds.t3.speaker_emb)

    def test_a_device_failure_is_raised(self):
        with self.assertRaisesRegex(RuntimeError, "CUDA error"):
            batch_chatterbox(SPEC, [request("Text 2...", 52), request("Text 2...", 52, "/broken.wav")])

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(chatterbox, "batch_chatterbox", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_chatterbox(SPEC, request("0 ends.", 43))
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_chatterbox.batch, batch_chatterbox)


if __name__ == "__main__":
    unittest.main()
