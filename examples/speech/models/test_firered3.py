import re
import sys
import unittest
from pathlib import Path
from types import ModuleType, SimpleNamespace
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import firered3
from examples.speech.models.firered3 import batch_firered3, synthesize_firered3

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"inference_cfg": 3.0}}


class Model:
    """A text is split at its bars, a sentence's tokens are its first number, and the codec
    decodes a latent into one sample, its first value."""

    device = torch.device("cpu")

    def __init__(self):
        self.tokenized = []
        self.tts_core = "core"
        self.redae = SimpleNamespace(sample_rate=1000, decode=lambda latents: (latents[..., 0], 1000))

    def _apply_frontend(self, text, language):
        return text, language, text.split("|")

    def _tokenize_text(self, text):
        self.tokenized.append(text)
        return torch.tensor([[int(re.findall(r"\d+", text)[-1])]])


def prompt(model, path):
    """A reference of 3 latents and 3 samples."""
    if path != "/ref.wav":
        raise FileNotFoundError(path)
    return torch.full((1, 3, 2), 0.5), "speaker", "patches", 3


def latents(core, prompts, tokens, seeds, **settings):
    """As many latents as the sentence's number, their value its seed; none for 99."""
    latents.calls.append(dict(tokens=[int(row) for row in tokens], seeds=seeds, prompts=prompts, **settings))
    return [
        None if int(row) == 99 else torch.full((int(row), 2), float(seed))
        for row, seed in zip(tokens, seeds, strict=True)
    ]


class FireRed3Tests(unittest.TestCase):
    def setUp(self):
        core = ModuleType("fireredtts3.core")
        core.cross_fade = lambda first, second, fade: torch.cat(
            [first, torch.full((1, 1), float(fade)), second], dim=1
        )
        tokenizer = ModuleType("fireredtts3.utils.text_tokenizer")
        tokenizer.MULTI_LANG_TAGS, tokenizer.MULTI_DIALECT_TAGS = (
            ["<|Polish|>", "<|English|>"],
            ["<|ZH_Sichuan|>"],
        )
        modules = {
            "fireredtts3": ModuleType("fireredtts3"),
            "fireredtts3.core": core,
            "fireredtts3.utils": ModuleType("fireredtts3.utils"),
            "fireredtts3.utils.text_tokenizer": tokenizer,
        }
        patcher = patch.dict(sys.modules, modules)
        patcher.start()
        self.addCleanup(patcher.stop)
        latents.calls = []

    def request(self, text, seed=43, language="pl", reference="/ref.wav"):
        voice = Voice(reference_audio=Path(reference), reference_text="Original.")
        return SynthesisRequest(text, language, voice, seed, "test")

    def run_batch(self, requests, spec=SPEC):
        model = Model()
        with (
            patch.object(firered3, "load_firered3", return_value=model) as load,
            patch.object(firered3, "_prompt", prompt),
            patch.object(firered3, "_latents", latents),
        ):
            return batch_firered3(spec, requests), model, load

    def test_sentences_run_together_and_a_take_joins_its_own(self):
        requests = [
            self.request("long text 4|2", seed=43),
            self.request("3", seed=44, language="en"),
            self.request("1|text 99", seed=45),
            self.request("5", language="xx"),
            self.request("5", reference="/missing.wav"),
        ]
        with patch.object(firered3, "ROWS", 3):
            (joined, single, capped, unknown, missing), model, load = self.run_batch(requests)
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual(model.tokenized[0], "<|Polish|><|sot|>Original.long text 4<|eot|>")
        self.assertEqual(model.tokenized[2], "<|English|><|sot|>Original.3<|eot|>")
        # The sentences are sorted by length and run 3 at a time, each with its take's seed.
        first, second = latents.calls
        self.assertEqual((first["tokens"], first["seeds"]), ([2, 3, 1], [43, 44, 45]))
        self.assertEqual((second["tokens"], second["seeds"]), ([99, 4], [45, 43]))
        self.assertEqual(first["prompts"][0][1:], ("speaker", "patches", 3))
        self.assertEqual(
            (first["inference_cfg"], first["n_timesteps"], first["stop_threshold"]), (3.0, 10, 0.5)
        )
        # 4 samples, the cross-fade of 50 ms, 2 samples: the prompt's 3 are cut off.
        self.assertEqual((joined.sample_rate, joined.samples.dtype), (1000, np.float32))
        self.assertEqual(joined.samples.tolist(), [43.0] * 4 + [50.0] + [43.0] * 2)
        self.assertEqual(single.samples.tolist(), [44.0] * 3)
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertEqual(str(unknown), "invalid language: xx")
        self.assertIsInstance(missing, FileNotFoundError)

    def test_a_device_failure_is_raised_and_another_is_the_groups(self):
        def broken(core, prompts, tokens, seeds, **settings):
            raise RuntimeError("CUDA error: device-side assert" if tokens[0] == 1 else "no memory")

        model = Model()
        with (
            patch.object(firered3, "load_firered3", return_value=model),
            patch.object(firered3, "_prompt", prompt),
            patch.object(firered3, "_latents", broken),
        ):
            failures = batch_firered3(SPEC, [self.request("2"), self.request("3")])
            self.assertEqual([str(failure) for failure in failures], ["no memory"] * 2)
            with self.assertRaisesRegex(RuntimeError, "CUDA error"):
                batch_firered3(SPEC, [self.request("1")])

    def test_the_loop_ends_each_sentence_apart(self):
        core = Core()
        prompts = [
            (torch.full((1, 12, 2), float(row)), torch.full((1, 4), 1.0), torch.zeros(1, 3, 3), 0)
            for row in range(4)
        ]
        prompts[3] = (torch.full((1, 4, 2), 3.0), torch.full((1, 4), 1.0), torch.zeros(1, 1, 3), 0)
        tokens = [torch.tensor([[2, 0, 0]]), torch.tensor([[9]]), torch.tensor([[99]]), torch.tensor([[7]])]
        with (
            patch.object(firered3, "Flow", NoiseFlow),
            patch.object(firered3, "MOST", 12),
            patch.object(firered3, "CHECK", 1),
        ):
            short, nine, capped, seven = firered3._latents(
                core, prompts, tokens, [43, 44, 45, 43], stop_threshold=0.5, n_timesteps=10, inference_cfg=2.0
            )
        # No sentence ends before its 6th patch; each patch is the noise of the sentence's seed.
        self.assertEqual((short.shape, nine.shape, seven.shape), ((24, 2), (36, 2), (28, 2)))
        self.assertIsNone(capped)
        generator = torch.Generator().manual_seed(43)
        noise = torch.cat([torch.randn(4, 2, generator=generator) for _ in range(7)])
        torch.testing.assert_close(seven, noise)
        torch.testing.assert_close(short, noise[:24])
        # The prompts are padded on the left and masked; the shortest sentence has 5 positions of 7.
        self.assertEqual(
            core.masks[0], [[1] * 7, [0, 0, 1, 1, 1, 1, 1], [0, 0, 1, 1, 1, 1, 1], [0, 0, 0, 0, 1, 1, 1]]
        )
        # The flow head reads the prompt's last latents, after zeros when the prompt has fewer than 8.
        first = NoiseFlow.steps[0]
        self.assertEqual(first["history"][0, :, 0].tolist(), [0.0] * 8)
        self.assertEqual(first["history"][3, :, 0].tolist(), [0.0] * 4 + [3.0] * 4)
        # And the backbone's outputs for the prompt's last patches: a prompt of one patch has one.
        self.assertEqual(first["recent"][0, :, 2].tolist(), [1.0, 1.0, 1.0])
        self.assertEqual(first["recent"][3, :, 2].tolist(), [0.0, 0.0, 1.0])
        # Sentences 0 and 3 have ended after 7 patches, half of the batch, and sentence 1 after 9.
        self.assertEqual([len(step["noise"]) for step in NoiseFlow.steps], [4] * 7 + [2] * 2 + [1] * 3)
        self.assertEqual(core.kept, [[1, 2], [1]])
        self.assertEqual(core.masks[-1], [[0, 0] + [1] * 17])

    def test_the_flow_is_the_models_for_each_sentence(self):
        torch.manual_seed(0)
        core = FlowCore()
        speakers, history, recent = torch.randn(3, 4), torch.randn(3, 8, 2), torch.randn(3, 3, 6)
        noise = torch.randn(3, 4, 2)
        for guidance in (2.0, 0.0):
            flow = firered3.Flow(core, speakers, 5, guidance)
            patch_, embeds = flow.step(history, recent, noise)
            for row in range(3):
                expected = core.flow_one_step(
                    history[row : row + 1],
                    core.dit_head(recent[row : row + 1]),
                    core.spk_proj_dit(speakers[row : row + 1]),
                    noise[row : row + 1],
                    flow.times,
                    guidance,
                )
                torch.testing.assert_close(patch_[row : row + 1], expected, atol=1e-5, rtol=1e-5)
            self.assertEqual(embeds.shape, (3, 1, 6))
            torch.testing.assert_close(embeds[:, 0, 0], patch_.sum(dim=(1, 2)))
        flow.keep(torch.tensor([True, False, True]))
        kept, _ = flow.step(history[::2], recent[::2], noise[::2])
        torch.testing.assert_close(kept, patch_[::2])
        self.assertEqual(flow.times.tolist()[0], 0.0)
        self.assertAlmostEqual(flow.times.tolist()[-1], 1.0, places=6)

    def test_a_checkpoint_reaches_the_loader(self):
        with patch.object(firered3, "checkpoint_file", return_value="/weights") as fetch:
            _, _, load = self.run_batch([])
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/weights"))
        fetch.assert_called_once_with(SPEC)

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(firered3, "batch_firered3", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_firered3(SPEC, self.request("3"))
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_firered3.batch, batch_firered3)


class Memory:
    def __init__(self, core, ends):
        self.core, self.ends, self.steps = core, ends, 0

    def batch_select_indices(self, indices):
        self.core.kept.append(indices.tolist())
        self.ends = self.ends[indices]


class Core:
    """A backbone whose state is the patch at which each sentence stops (its first token)
    and the patches made; its output holds both, and 1 where the input is a prompt's patch."""

    device = torch.device("cpu")
    patch_size, history_patches, history_length, redae_dim = 4, 2, 8, 2

    def __init__(self):
        self.masks, self.kept = [], []
        self.backbone_llm = self.backbone
        self.backbone_llm.__dict__["embed_tokens"] = lambda tokens: torch.stack(
            [
                tokens.float(),
                torch.zeros_like(tokens, dtype=torch.float),
                torch.zeros_like(tokens, dtype=torch.float),
            ],
            dim=-1,
        )
        self.spk_proj_llm = lambda speaker: torch.zeros(len(speaker), 3)
        self.stop_head = lambda hidden: torch.where(hidden[:, 1:2] >= hidden[:, :1], 10.0, -10.0)

    def backbone(self, inputs_embeds, attention_mask, use_cache, past_key_values=None):
        assert use_cache
        self.masks.append(attention_mask.tolist())
        if past_key_values is None:
            # A row is padding, the speaker, the tokens and the prompt's patches: the first token is the first nonzero value.
            first = (inputs_embeds[:, :, 0] != 0).float().argmax(dim=1)
            past_key_values = Memory(self, inputs_embeds[torch.arange(len(inputs_embeds)), first, 0])
            patches = torch.stack([torch.arange(inputs_embeds.shape[1]) > at for at in first]).float()
            patches = patches * (inputs_embeds[:, :, 0] == 0)
        else:
            past_key_values.steps += 1
            patches = torch.zeros(inputs_embeds.shape[:2])
        hidden = torch.stack(
            [
                past_key_values.ends[:, None].expand_as(patches),
                torch.full_like(patches, past_key_values.steps),
                patches,
            ],
            dim=-1,
        )
        return SimpleNamespace(past_key_values=past_key_values, last_hidden_state=hidden)

    def patch_encoder(self, latents):
        raise AssertionError("the prompts are encoded once per reference")


class NoiseFlow:
    """A flow head whose patch is its noise."""

    steps = []

    def __init__(self, core, speakers, n_timesteps, inference_cfg):
        assert (speakers.shape, n_timesteps, inference_cfg) == ((4, 4), 10, 2.0)
        NoiseFlow.steps = []

    def keep(self, rows):
        pass

    def step(self, history, recent, noise):
        NoiseFlow.steps.append(dict(history=history, recent=recent, noise=noise))
        return noise, torch.zeros(len(noise), 1, 3)


class FlowCore:
    """A flow head of one layer, and the model's `_flow_one_step` for one sentence."""

    patch_size = 4

    def __init__(self):
        self.dit_head, self.spk_proj_dit = torch.nn.Linear(6, 5), torch.nn.Linear(4, 4)
        self.layer = torch.nn.Linear(2 + 5 + 4, 2)

    def dit(self, x, t):
        return torch.tanh(self.layer(x)) * (1 + t.view(-1, 1, 1))

    def patch_encoder(self, latents):
        assert latents.shape[0] == 1
        embeds = torch.zeros(1, latents.shape[1] // 4, 6)
        embeds[0, :, 0] = latents.reshape(-1, 4, 2).sum(dim=(1, 2))
        return embeds

    def flow_one_step(self, hist_latents, backbone_cond, spk_cond, x0, t_span, inference_cfg):
        xt = torch.cat([hist_latents, x0], dim=1)
        cond = torch.cat(
            [backbone_cond.repeat_interleave(4, dim=1), spk_cond.unsqueeze(1).repeat(1, 12, 1)], dim=-1
        )
        for ti, t in enumerate(t_span[:-1]):
            dt = t_span[ti + 1] - t
            t_in = t.view(-1, 1, 1)
            x_in = torch.cat([xt, cond], dim=2)
            if inference_cfg > 0:
                x_in = torch.cat([x_in, torch.cat([xt, cond * 0], dim=2)], dim=0)
                t_in = t_in.expand(2, -1, -1)
            vt = self.dit(x=x_in, t=t_in)
            if inference_cfg > 0:
                vt_cond, vt_cfg = vt.chunk(2, dim=0)
                vt = (1.0 + inference_cfg) * vt_cond - inference_cfg * vt_cfg
            xt[:, -4:] = xt[:, -4:] + dt.view(-1, 1, 1) * vt[:, -4:]
        return xt[:, -4:]


if __name__ == "__main__":
    unittest.main()
