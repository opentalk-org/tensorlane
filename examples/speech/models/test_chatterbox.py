import sys
import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import chatterbox
from examples.speech.models.chatterbox import batch_chatterbox, synthesize_chatterbox

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"temperature": 0.6}}
# What T3 says for a text that starts with this digit: its tokens (the last one for ever), or
# 30 tokens drawn from ten of rising probability.
SCRIPTS = {0: [3, 4, 11], 1: [5], 2: None}
START, STOP = 10, 11


class Positions:
    def get_fixed_embedding(self, at):
        return torch.full((1, 1, 1), 100.0 * at)


class T3:
    """A prompt of one position for the voice, the text and the start token; the state it
    hands on is each row's script and how many tokens it has read."""

    hp = SimpleNamespace(
        start_speech_token=START, stop_speech_token=STOP, start_text_token=8, stop_text_token=9
    )
    speech_pos_emb = Positions()

    def __init__(self):
        self.prompts, self.steps = [], []

    def prepare_input_embeds(self, *, t3_cond, text_tokens, speech_tokens, cfg_weight):
        assert speech_tokens.tolist() == [[START], [START]] and text_tokens.dtype == torch.long
        assert text_tokens[:, 0].tolist() == [8, 8] and text_tokens[:, -1].tolist() == [9, 9]
        # The row without the text says nothing: guidance moves no logit of these scripts.
        embeds = torch.full((2, text_tokens.shape[1] + 2, 1), float(text_tokens[0, 1]))
        embeds[1] = -1.0
        return embeds, None

    def tfmr(self, inputs_embeds, attention_mask, use_cache, past_key_values=None):
        if past_key_values is None:
            self.prompts.append(attention_mask.tolist())
            state = (inputs_embeds[:, -2, 0], 0)
        else:
            self.steps.append((inputs_embeds[:, 0, 0].tolist(), attention_mask.shape))
            state = (past_key_values[0], past_key_values[1] + 1)
        output = Output([torch.stack([state[0], torch.full_like(state[0], state[1])], dim=-1)[:, None]])
        output.past_key_values = state
        return output

    def speech_head(self, hidden):
        logits = torch.full((len(hidden), 12), -1e9)
        for row, (script, step) in enumerate(hidden.tolist()):
            tokens = SCRIPTS.get(int(script), [])
            if tokens is None and step < 30:
                logits[row, :10] = torch.arange(10) * 0.1
            elif tokens is None:
                logits[row, STOP] = 0.0
            elif tokens:
                logits[row, tokens[min(int(step), len(tokens) - 1)]] = 0.0
            else:
                logits[row] = 0.0
        return logits

    def speech_emb(self, token):
        return token[..., None].float()


class Output(tuple):
    past_key_values = None


class Model:
    """The decoder returns 4 samples per speech token and fails on the voice of /broken.wav."""

    sr = 1000
    device = "cpu"

    def __init__(self):
        self.t3, self.encoded, self.decoded = T3(), [], []
        self.conds = SimpleNamespace(
            t3=SimpleNamespace(emotion_adv=torch.full((1, 1, 1), 0.5)), gen="built-in"
        )
        self.s3gen = SimpleNamespace(inference=self.inference)
        self.watermarker = SimpleNamespace(apply_watermark=lambda wav, sample_rate: wav)
        self.tokenizer = SimpleNamespace(text_to_tokens=self.text_to_tokens)

    def text_to_tokens(self, text, language_id):
        # A text of script n has n + 1 tokens.
        script = int(text[0])
        self.language = language_id
        return torch.IntTensor([[script] * (script + 1)])

    def prepare_conditionals(self, path, exaggeration):
        self.encoded.append((path, exaggeration))
        self.conds = SimpleNamespace(t3=None, gen=f"voice of {path}")

    def inference(self, speech_tokens, ref_dict):
        self.decoded.append(dict(tokens=speech_tokens.tolist(), voice=ref_dict, draw=torch.rand(1).item()))
        if ref_dict == "voice of /broken.wav":
            raise RuntimeError("CUDA error: device-side assert triggered")
        if ref_dict == "voice of /odd.wav":
            raise ValueError("no audio")
        return torch.full((1, 4 * len(speech_tokens)), 0.1), None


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
        }
        patches = [
            patch.dict(sys.modules, modules),
            patch.object(chatterbox, "load_chatterbox", return_value=(self.model, self.model.conds)),
        ]
        for started in patches:
            started.start()
            self.addCleanup(started.stop)

    def test_takes_decode_together_each_with_its_voice_cap_and_failure(self):
        requests = [
            request("0 ends.", 43),
            request("1 never ends.", 44),
            request("0 other language.", 45, language="xx"),
            request("0 odd.", 46, "/odd.wav"),
            SynthesisRequest("0 built in.", "PL", Voice(), 47, "test"),
        ]
        first, capped, language, odd, built_in = batch_chatterbox(SPEC, requests)
        self.assertEqual(chatterbox.load_chatterbox.call_args.args, ("exact", "pinned", None))
        # Two speech tokens of 4 samples each, without the last one's.
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (1000, np.float32, 4))
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIsInstance(language, ValueError)
        self.assertIsInstance(odd, ValueError)
        self.assertEqual(len(built_in.samples), 4)
        self.assertEqual(self.model.language, "pl")
        self.assertEqual(self.model.encoded, [("/ref.wav", 0.5), ("/odd.wav", 0.5)])
        decoded = self.model.decoded
        self.assertEqual([call["tokens"] for call in decoded], [[3, 4]] * 3)
        self.assertEqual(
            [call["voice"] for call in decoded], ["voice of /odd.wav", "voice of /ref.wav", "built-in"]
        )
        expected = []
        for seed in (46, 43, 47):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call["draw"] for call in decoded], expected)
        # Shortest text first, each take as two rows: prompts of 6, 6, 6 and 7 positions, padded on the left.
        self.assertEqual(self.model.t3.prompts, [[[0, 1, 1, 1, 1, 1, 1]] * 6 + [[1, 1, 1, 1, 1, 1, 1]] * 2])
        steps = self.model.t3.steps
        # Each token goes back in on both rows of its take, with its position in the take added.
        self.assertEqual(steps[0], ([103.0, 103.0] * 3 + [105.0, 105.0], (8, 8)))
        self.assertEqual(steps[1], ([204.0, 204.0] * 3 + [205.0, 205.0], (8, 9)))
        self.assertEqual(len(steps), 999)

    def test_a_take_samples_from_its_seed_in_any_batch(self):
        def tokens(requests):
            self.model.decoded.clear()
            batch_chatterbox(SPEC, requests)
            return [call["tokens"] for call in self.model.decoded]

        (alone,) = tokens([request("2 any token.", 7)])
        other, ends, together = tokens(
            [request("0 ends.", 1), request("2 any token.", 7), request("2 any.", 8)]
        )
        self.assertEqual(ends, [3, 4])
        self.assertEqual(together, alone)
        self.assertNotEqual(other[:20], alone[:20])
        self.assertEqual(len(alone), 30)
        self.assertGreater(len(set(alone)), 4)

    def test_takes_decode_in_groups_of_texts_of_similar_length(self):
        texts = ["0" + "." * n for n in (9, 1, 8, 2, 7, 3, 6, 4, 5, 10)]
        outputs = batch_chatterbox(SPEC, [request(text, 1) for text in texts])
        self.assertEqual([len(audio.samples) for audio in outputs], [4] * 10)
        self.assertEqual([len(mask) for mask in self.model.t3.prompts], [16, 4])

    def test_a_device_failure_is_raised(self):
        with self.assertRaisesRegex(RuntimeError, "CUDA error"):
            batch_chatterbox(SPEC, [request("0 ends.", 43), request("0 ends.", 44, "/broken.wav")])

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
