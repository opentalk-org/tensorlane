import sys
import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import chatterbox_turbo
from examples.speech.models.chatterbox_turbo import batch_chatterbox_turbo, synthesize_chatterbox_turbo

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"temperature": 0.6}}


# What T3 says for a text that starts with this digit: its tokens (the last one for ever), or
# 30 tokens drawn from ten of rising probability.
SCRIPTS = {0: [3, 4, 11], 1: [5], 2: None}
START, STOP = 10, 11


class Output(tuple):
    past_key_values = None


class T3:
    """A prompt of one position for the voice, the text and the start token; the state it
    hands on is each row's script and how many tokens it has read."""

    hp = SimpleNamespace(start_speech_token=START, stop_speech_token=STOP)

    def __init__(self):
        self.prompts, self.steps = [], []

    def prepare_input_embeds(self, *, t3_cond, text_tokens, speech_tokens, cfg_weight):
        assert speech_tokens.tolist() == [[START]] and cfg_weight == 0.0
        return torch.full((1, text_tokens.shape[1] + 2, 1), float(text_tokens[0, 0])), None

    def tfmr(self, inputs_embeds, attention_mask, position_ids, use_cache, past_key_values=None):
        if past_key_values is None:
            self.prompts.append((attention_mask.tolist(), position_ids.tolist()))
            state = (inputs_embeds[:, -1, 0], 0)
        else:
            self.steps.append((position_ids[:, 0].tolist(), attention_mask.shape[1]))
            state = (past_key_values[0], past_key_values[1] + 1)
        output = Output([torch.stack([state[0], torch.full_like(state[0], state[1])], dim=-1)[:, None]])
        output.past_key_values = state
        return output

    def speech_head(self, hidden):
        logits = torch.full((len(hidden), 12), -torch.inf)
        for row, (script, step) in enumerate(hidden.tolist()):
            tokens = SCRIPTS[int(script)]
            if tokens is None and step < 30:
                logits[row, :10] = torch.arange(10) * 0.1
            elif tokens is None:
                logits[row, STOP] = 0.0
            else:
                logits[row, tokens[min(int(step), len(tokens) - 1)]] = 0.0
        return logits

    def speech_emb(self, token):
        return token[..., None].float()


class Model:
    """The decoder returns one sample per speech token and fails on the voice of /broken.wav."""

    sr = 1000
    device = "cpu"

    def __init__(self):
        self.t3, self.encoded, self.decoded = T3(), [], []
        self.conds = SimpleNamespace(t3=None, gen="built-in voice")
        self.s3gen = SimpleNamespace(inference=self.inference)
        self.watermarker = SimpleNamespace(apply_watermark=lambda wav, sample_rate: wav)

    def tokenizer(self, text, **options):
        # A text of script n has n + 1 tokens.
        script = int(text[0])
        return SimpleNamespace(input_ids=torch.tensor([[script] * (script + 1)]))

    def prepare_conditionals(self, path):
        if path == "/short.wav":
            raise AssertionError("Audio prompt must be longer than 5 seconds!")
        self.encoded.append(path)
        self.conds = SimpleNamespace(t3=None, gen=f"voice of {path}")

    def inference(self, speech_tokens, ref_dict, n_cfm_timesteps):
        self.decoded.append(dict(tokens=speech_tokens.tolist(), voice=ref_dict, draw=torch.rand(1).item()))
        if ref_dict == "voice of /broken.wav":
            raise RuntimeError("CUDA error: device-side assert triggered")
        if ref_dict == "voice of /odd.wav":
            raise ValueError("no audio")
        return torch.full((1, len(speech_tokens)), 0.1), None


def request(text, seed, reference="/ref.wav"):
    return SynthesisRequest(
        text, "en", Voice(reference_audio=reference, reference_text="Original."), seed, "test"
    )


class ChatterboxTurboTests(unittest.TestCase):
    def setUp(self):
        self.model = Model()
        self.addCleanup(chatterbox_turbo.conditionals.cache_clear)
        modules = {
            "chatterbox": MagicMock(),
            "chatterbox.tts_turbo": SimpleNamespace(punc_norm=lambda text: text),
            "chatterbox.models": MagicMock(),
            "chatterbox.models.s3gen": MagicMock(),
            "chatterbox.models.s3gen.const": SimpleNamespace(S3GEN_SIL=9),
        }
        patches = [
            patch.dict(sys.modules, modules),
            patch.object(
                chatterbox_turbo, "load_chatterbox_turbo", return_value=(self.model, self.model.conds)
            ),
        ]
        for started in patches:
            started.start()
            self.addCleanup(started.stop)
        self.stop_load = patches[1].stop

    def test_takes_decode_together_each_with_its_voice_cap_and_failure(self):
        requests = [
            request("0 ends.", 43),
            request("1 never ends.", 44),
            request("0 short reference.", 45, "/short.wav"),
            request("0 odd.", 46, "/odd.wav"),
            SynthesisRequest("0 built in.", "en", Voice(), 47, "test"),
        ]
        first, capped, short, odd, built_in = batch_chatterbox_turbo(SPEC, requests)
        self.assertEqual(chatterbox_turbo.load_chatterbox_turbo.call_args.args, ("exact", "pinned", None))
        # Two speech tokens and the decoder's three of silence.
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (1000, np.float32, 5))
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIsInstance(short, AssertionError)
        self.assertIsInstance(odd, ValueError)
        self.assertEqual(len(built_in.samples), 5)
        self.assertEqual(self.model.encoded, ["/ref.wav", "/odd.wav"])
        decoded = self.model.decoded
        self.assertEqual([call["tokens"] for call in decoded], [[3, 4, 9, 9, 9]] * 3)
        self.assertEqual(
            [call["voice"] for call in decoded], ["voice of /odd.wav", "voice of /ref.wav", "built-in voice"]
        )
        expected = []
        for seed in (46, 43, 47):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call["draw"] for call in decoded], expected)
        # Shortest text first: prompts of 3, 3, 3 and 4 positions, padded on the left, with positions from each prompt's start.
        ((mask, positions),) = self.model.t3.prompts
        self.assertEqual(mask, [[0, 1, 1, 1]] * 3 + [[1, 1, 1, 1]])
        self.assertEqual(positions, [[0, 0, 1, 2]] * 3 + [[0, 1, 2, 3]])
        steps = self.model.t3.steps
        self.assertEqual(steps[:2], [([3, 3, 3, 4], 5), ([4, 4, 4, 5], 6)])
        # The first token comes from the prompt, and 1000 more are read back.
        self.assertEqual(len(steps), 1000)

    def test_a_take_samples_from_its_seed_in_any_batch(self):
        def tokens(requests):
            self.model.decoded.clear()
            batch_chatterbox_turbo(SPEC, requests)
            return [call["tokens"][:-3] for call in self.model.decoded]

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
        outputs = batch_chatterbox_turbo(SPEC, [request(text, 1) for text in texts])
        self.assertEqual([len(audio.samples) for audio in outputs], [5] * 10)
        self.assertEqual([len(mask) for mask, _ in self.model.t3.prompts], [8, 2])

    def test_inference_settings_reach_the_sampler(self):
        spec = dict(SPEC, inference={"top_k": 1, "temperature": 0.6})
        batch_chatterbox_turbo(spec, [request("2 any token.", 7)])
        self.assertEqual(self.model.decoded[0]["tokens"], [9] * 33)

    def test_a_device_failure_is_raised(self):
        with self.assertRaisesRegex(RuntimeError, "CUDA error"):
            batch_chatterbox_turbo(SPEC, [request("0 ends.", 43), request("0 ends.", 44, "/broken.wav")])

    def test_checkpoint_replaces_the_t3_weights(self):
        self.stop_load()
        model = SimpleNamespace(
            t3=MagicMock(), conds="built-in voice", norm_loudness=lambda wav, sr: wav * np.float64(0.5)
        )
        turbo = MagicMock()
        turbo.ChatterboxTurboTTS.from_local.return_value = model
        hub = MagicMock()
        hub.snapshot_download.return_value = "/snapshot"
        safetensors = MagicMock()
        safetensors.load_file.return_value = {"tfmr.wte.weight": 1, "speech_head.weight": 2}
        modules = {"chatterbox.tts_turbo": turbo, "huggingface_hub": hub, "safetensors.torch": safetensors}
        self.addCleanup(chatterbox_turbo.load_chatterbox_turbo.cache_clear)
        with patch.dict(sys.modules, modules):
            loaded = chatterbox_turbo.load_chatterbox_turbo("exact", "pinned", "/row.safetensors")
        self.assertEqual(loaded, (model, "built-in voice"))
        self.assertEqual(hub.snapshot_download.call_args.args, ("exact",))
        self.assertEqual(hub.snapshot_download.call_args.kwargs["revision"], "pinned")
        self.assertEqual(turbo.ChatterboxTurboTTS.from_local.call_args.args[0], "/snapshot")
        safetensors.load_file.assert_called_once_with("/row.safetensors")
        model.t3.load_state_dict.assert_called_once_with({"speech_head.weight": 2})
        self.assertEqual(model.norm_loudness(np.ones(2, dtype=np.float32), 1000).dtype, np.float32)

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(
                chatterbox_turbo, "batch_chatterbox_turbo", return_value=[GenerationLimitError("cap")]
            ) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_chatterbox_turbo(SPEC, request("0 ends.", 43))
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_chatterbox_turbo.batch, batch_chatterbox_turbo)


if __name__ == "__main__":
    unittest.main()
