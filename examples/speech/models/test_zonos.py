import sys
import unittest
from types import ModuleType, SimpleNamespace
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import zonos
from examples.speech.models.zonos import batch_zonos, synthesize_zonos

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"max_new_tokens": 5}}
END, MASKED = 1024, 1025


def sampling_module():
    """Zonos's sampler, without its filters: it draws through the module's `multinomial`."""
    module = ModuleType("zonos.sampling")
    module.multinomial = lambda probabilities, num_samples: 1 / 0

    def sample_from_logits(logits, generated_tokens=None, **parameters):
        module.sampled.append(parameters)
        return module.multinomial(torch.softmax(logits, dim=-1), num_samples=1)

    module.sample_from_logits, module.sampled = sample_from_logits, []
    return module


def pattern_module():
    module = ModuleType("zonos.codebook_pattern")
    module.apply_delay_pattern = lambda codes, mask: torch.stack(
        [
            torch.nn.functional.pad(codes, (0, codes.shape[1]), value=mask)[:, book].roll(book + 1)
            for book in range(codes.shape[1])
        ],
        dim=1,
    )
    module.revert_delay_pattern = lambda codes: torch.stack(
        [codes[:, book, book + 1 : codes.shape[2] - 9 + book + 1] for book in range(9)], dim=1
    )
    return module


class Model:
    """A text starts with the frame at which its take draws the end token, which its
    conditioning and then its attention cache hold. The decoder returns 3 samples per frame,
    the first codebook's code."""

    device = torch.device("cpu")
    eos_token_id, masked_token_id = END, MASKED

    def __init__(self):
        self.conditionings, self.steps = [], []
        self.autoencoder = SimpleNamespace(
            sampling_rate=44100, decode=lambda codes: codes[:, :1].repeat_interleave(3, dim=-1) / 1024
        )

    def prepare_conditioning(self, conditioning):
        self.conditionings.append(conditioning)
        (text,), _ = conditioning["espeak"]
        return torch.full((2, 2, 1), float(text.split()[0]))

    def setup_cache(self, batch_size, max_seqlen):
        return SimpleNamespace(
            seqlen_offset=0,
            lengths_per_sample=torch.zeros(batch_size, dtype=torch.int32),
            key_value_memory_dict={0: (torch.zeros(batch_size, max_seqlen), None)},
        )

    def embed_codes(self, codes):
        return torch.zeros(len(codes), 1, 1)

    def logits(self, ends, frame):
        logits = torch.full((len(ends), 9, 1026), -torch.inf)
        logits[:, :, :10] = 0.0
        logits[ends <= frame, 0, :10] = -torch.inf
        logits[ends <= frame, 0, END] = 0.0
        return logits

    def _compute_logits(self, hidden, cache, cfg_scale):
        assert hidden.shape == (2, 3, 1) and cfg_scale == 2.0 and cache.lengths_per_sample.tolist() == [0, 0]
        cache.key_value_memory_dict[0][0][:, 0] = hidden[:, 0, 0]
        return self.logits(hidden[:1, 0, 0], 1)


class ScriptedSteps:
    """The steps of `Model`'s takes."""

    def __init__(self, model, caches, sizes, cfg_scale):
        assert set(sizes) == {3} and cfg_scale == 2.0
        ends = torch.stack([cache.key_value_memory_dict[0][0][0, 0] for cache in caches])
        self.model, self.ends, self.frame = model, ends, 1

    def step(self, ids):
        assert len(ids) == len(self.ends)
        self.frame += 1
        self.model.steps.append(self.ends.tolist())
        return self.model.logits(self.ends, self.frame)

    def keep(self, rows):
        self.ends = self.ends[rows]


def rotate(x, rotation):
    """Zonos's `apply_rotary_emb`."""
    pairs = x.float().reshape(*x.shape[:-1], -1, 2)
    rotation = rotation.view(-1, pairs.size(1), 1, pairs.size(3), 2)
    turned = torch.stack(
        [
            pairs[..., 0] * rotation[..., 0] - pairs[..., 1] * rotation[..., 1],
            pairs[..., 1] * rotation[..., 0] + pairs[..., 0] * rotation[..., 1],
        ],
        -1,
    )
    return turned.flatten(3).type_as(x)


class Backbone(torch.nn.Module):
    """Zonos's transformer, small: 2 layers of 4 heads on 2 key heads, and its forward over
    a whole sequence, which also returns each layer's keys and values as its cache holds them."""

    def __init__(self, width=16, heads=4, key_heads=2):
        super().__init__()
        size = width // heads
        self.layers = torch.nn.ModuleList()
        for _ in range(2):
            layer = torch.nn.Module()
            layer.norm, layer.norm2 = torch.nn.LayerNorm(width), torch.nn.LayerNorm(width)
            layer.mixer = torch.nn.Module()
            layer.mixer.in_proj = torch.nn.Linear(width, (heads + 2 * key_heads) * size, bias=False)
            layer.mixer.out_proj = torch.nn.Linear(width, width, bias=False)
            layer.mixer.num_heads, layer.mixer.num_heads_kv, layer.mixer.head_dim = heads, key_heads, size
            layer.mlp = torch.nn.Sequential(torch.nn.Linear(width, width), torch.nn.SiLU())
            self.layers.append(layer)
        self.norm_f = torch.nn.LayerNorm(width)
        angles = torch.outer(torch.arange(64), 1.0 / (10000 ** (torch.arange(0, size, 2) / size)))
        self.freqs_cis = torch.stack([angles.cos(), angles.sin()], dim=-1)

    def forward(self, x, first=0):
        rows, length, _ = x.shape
        rotation = self.freqs_cis[first : first + length].expand(rows, -1, -1, -1)
        memories = []
        for layer in self.layers:
            mixer = layer.mixer
            heads, key_heads, size = mixer.num_heads, mixer.num_heads_kv, mixer.head_dim
            q, k, v = mixer.in_proj(layer.norm(x)).split(
                [heads * size, key_heads * size, key_heads * size], dim=-1
            )
            q = rotate(q.view(rows, length, heads, size), rotation)
            k = rotate(k.view(rows, length, key_heads, size), rotation)
            v = v.view(rows, length, key_heads, size)
            memories.append(torch.stack([k, v], dim=2))
            y = torch.nn.functional.scaled_dot_product_attention(
                q.transpose(1, 2), k.transpose(1, 2), v.transpose(1, 2), is_causal=True, enable_gqa=True
            )
            x = x + mixer.out_proj(y.transpose(1, 2).reshape(rows, length, heads * size))
            x = x + layer.mlp(layer.norm2(x))
        return self.norm_f(x), memories


def make_cond_dict(text, language, speaker, device):
    assert language in ("pl", "en-us"), "Please pick a supported language"
    return {"espeak": ([text], [language]), "speaker": speaker, "fmax": torch.full((1, 1, 1), 22050.0)}


class ZonosTests(unittest.TestCase):
    def setUp(self):
        conditioning = ModuleType("zonos.conditioning")
        conditioning.make_cond_dict = make_cond_dict
        self.sampling = sampling_module()
        rotary = ModuleType("zonos.backbone._torch")
        rotary.apply_rotary_emb = rotate
        package = ModuleType("zonos")
        package.sampling = self.sampling
        modules = {
            "zonos": package,
            "zonos.conditioning": conditioning,
            "zonos.sampling": self.sampling,
            "zonos.codebook_pattern": pattern_module(),
            "zonos.backbone": ModuleType("zonos.backbone"),
            "zonos.backbone._torch": rotary,
        }
        patcher = patch.dict(sys.modules, modules)
        patcher.start()
        self.addCleanup(patcher.stop)

    def request(self, text, seed=43, reference="/ref.wav", language="pl"):
        return SynthesisRequest(
            text, language, Voice(reference_audio=reference, reference_text="x"), seed, "test"
        )

    def run_batch(self, requests, spec=SPEC):
        model = Model()
        with (
            patch.object(zonos, "load_zonos", return_value=model) as load,
            patch.object(zonos, "_speaker", return_value=torch.ones(1, 1, 2)) as speaker,
            patch.object(zonos, "Steps", ScriptedSteps),
        ):
            return batch_zonos(spec, requests), model, load, speaker

    def test_takes_end_apart_and_leave_the_batch(self):
        requests = [
            self.request("5 long"),
            self.request("99 never ends"),
            self.request("3"),
            self.request("3", language="xx"),
        ]
        with patch.object(zonos, "CHECK", 1):
            (four, capped, two, failed), model, load, speaker = self.run_batch(requests)
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual(speaker.call_args.args, (model, "/ref.wav"))
        self.assertEqual((four.sample_rate, four.samples.dtype, len(four.samples)), (44100, np.float32, 12))
        self.assertEqual(len(two.samples), 6)
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIsInstance(failed, AssertionError)
        self.assertEqual(model.conditionings[0]["espeak"], (["5 long"], ["pl"]))
        self.assertEqual(model.conditionings[0]["speaker"].shape, (1, 1, 2))
        # The texts are sorted by length; a finished take stays in the batch until half of it has ended.
        self.assertEqual(model.steps, [[3.0, 5.0, 99.0]] * 12 + [[99.0]])
        self.assertEqual(self.sampling.sampled[0], {"min_p": 0.1})
        with self.assertRaises(ZeroDivisionError):
            self.sampling.multinomial(None, num_samples=1)

    def test_each_take_draws_from_its_seed_whatever_its_batch(self):
        spec = {"model_id": "exact", "revision": "pinned"}
        (alone,), *_ = self.run_batch([self.request("9", seed=43)], spec)
        (other, same, unvoiced), model, *_ = self.run_batch(
            [self.request("9", seed=44), self.request("9", seed=43), self.request("9", reference=None)], spec
        )
        self.assertEqual(len(alone.samples), 24)
        # The takes end at step 16, which the look after step 23 finds.
        self.assertEqual(len(model.steps), 23)
        self.assertEqual(same.samples.tolist(), alone.samples.tolist())
        self.assertNotEqual(other.samples.tolist(), alone.samples.tolist())
        self.assertEqual([c["speaker"] is None for c in model.conditionings], [False, False, True])
        self.assertEqual(unvoiced.samples.tolist(), alone.samples.tolist())

    def test_a_device_failure_is_raised_and_another_is_the_groups(self):
        def broken(model, prefixes, seeds, **settings):
            raise RuntimeError("CUDA error: device-side assert" if len(seeds) == 1 else "no memory")

        with (
            patch.object(zonos, "load_zonos", return_value=Model()),
            patch.object(zonos, "_speaker", return_value=torch.ones(1, 1, 2)),
            patch.object(zonos, "_codes", broken),
        ):
            failures = batch_zonos(SPEC, [self.request("3"), self.request("5")])
            self.assertEqual([str(failure) for failure in failures], ["no memory"] * 2)
            with self.assertRaisesRegex(RuntimeError, "CUDA error"):
                batch_zonos(SPEC, [self.request("3")])

    def test_a_step_is_the_transformers_forward_for_each_take(self):
        torch.manual_seed(0)
        backbone = Backbone()
        embedding, head = torch.nn.Embedding(1026, 16), torch.nn.Linear(16, 1030)
        model = SimpleNamespace(
            device=torch.device("cpu"),
            backbone=backbone,
            embed_codes=lambda codes: embedding(codes).sum(dim=1),
            apply_heads=lambda hidden: torch.stack([head(hidden) + book for book in range(9)], dim=1),
        )
        # Three takes whose conditioning is 5, 2 and 3 positions long, each with and without it.
        sizes = [5, 2, 3]
        sequences = [torch.randn(2, size, 16) for size in sizes]
        caches = []
        for sequence, size in zip(sequences, sizes, strict=True):
            _, memories = backbone(sequence, first=5 - size)
            caches.append(
                SimpleNamespace(
                    key_value_memory_dict={layer: (memory, None) for layer, memory in enumerate(memories)}
                )
            )
        with torch.inference_mode(), patch.object(zonos, "WINDOW", 4):
            steps = zonos.Steps(model, caches, sizes, 2.0)
            # 7 steps cross a window, and the middle take leaves after the third.
            for step in range(7):
                ids = torch.randint(0, 1024, (len(sequences), 9, 1))
                sequences = [
                    torch.cat([sequence, model.embed_codes(row[None]).repeat(2, 1, 1)], dim=1)
                    for sequence, row in zip(sequences, ids, strict=True)
                ]
                logits = steps.step(ids)
                self.assertEqual(logits.shape, (len(ids), 9, 1030))
                for sequence, row in zip(sequences, logits, strict=True):
                    hidden, _ = backbone(sequence)
                    with_text, without = model.apply_heads(hidden[:, -1:]).squeeze(2)
                    expected = without + (with_text - without) * 2.0
                    torch.testing.assert_close(row[..., :1025], expected[..., :1025], atol=1e-4, rtol=1e-4)
                    self.assertTrue(torch.isinf(row[..., 1025:]).all())
                if step == 2:
                    steps.keep(torch.tensor([True, False, True]))
                    del sequences[1]
        self.assertEqual(steps.keys[0].shape, (4, 2, 12, 4))

    def test_a_checkpoint(self):
        spec = {"model_id": "exact", "revision": "pinned", "checkpoint": {"project": "tts", "id": "step-1"}}
        with patch.object(zonos, "checkpoint_file", return_value="/blob.safetensors") as fetch:
            _, model, load, _ = self.run_batch([self.request("3", language="en")], spec)
        self.assertEqual(fetch.call_args.args, (spec,))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/blob.safetensors"))
        self.assertEqual(model.conditionings[0]["espeak"][1], ["en-us"])

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(zonos, "batch_zonos", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_zonos(SPEC, self.request("3"))
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_zonos.batch, batch_zonos)


if __name__ == "__main__":
    unittest.main()
