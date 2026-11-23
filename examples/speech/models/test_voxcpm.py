import unittest
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import voxcpm
from examples.speech.models.voxcpm import batch_voxcpm, synthesize_voxcpm

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"cfg_value": 1.5}}
WIDTH, HEADS, PATCH, LATENT = 8, 2, 2, 3


def turned(x, positions, rope):
    cos, sin = rope.cos_cached[positions], rope.sin_cached[positions]
    return x * cos + torch.cat((-x[..., 2:], x[..., :2]), dim=-1) * sin


class Layer(torch.nn.Module):
    scale_depth, num_hidden_layers, use_mup = 1.4, 2, True

    def __init__(self):
        super().__init__()
        self.input_layernorm, self.post_attention_layernorm = (
            torch.nn.LayerNorm(WIDTH),
            torch.nn.LayerNorm(WIDTH),
        )
        self.mlp = torch.nn.Sequential(torch.nn.Linear(WIDTH, WIDTH), torch.nn.SiLU())
        self.self_attn = attention = torch.nn.Module()
        attention.num_heads, attention.num_key_value_heads, attention.head_dim = HEADS, 1, WIDTH // HEADS
        attention.q_proj, attention.o_proj = torch.nn.Linear(WIDTH, WIDTH), torch.nn.Linear(WIDTH, WIDTH)
        attention.k_proj, attention.v_proj = torch.nn.Linear(WIDTH, 4), torch.nn.Linear(WIDTH, 4)


class LanguageModel(torch.nn.Module):
    """MiniCPM's decoder with two small layers, reading a whole sequence."""

    def __init__(self, rotary):
        super().__init__()
        self.layers, self.norm = torch.nn.ModuleList([Layer(), Layer()]), torch.nn.LayerNorm(WIDTH)
        self.embed_tokens = torch.nn.Embedding(110, WIDTH)
        self.rope_emb = None
        if rotary:
            angles = torch.arange(256)[:, None] * torch.tensor([0.5, 0.1, 0.5, 0.1])
            self.rope_emb = SimpleNamespace(cos_cached=angles.cos(), sin_cached=angles.sin())

    def forward(self, inputs_embeds, is_causal):
        x, cache = inputs_embeds, []
        positions = torch.arange(x.shape[1])
        for layer in self.layers:
            attention = layer.self_attn
            normed = layer.input_layernorm(x)
            query = attention.q_proj(normed).view(1, -1, HEADS, 4).transpose(1, 2)
            key = attention.k_proj(normed).view(1, -1, 1, 4).transpose(1, 2)
            value = attention.v_proj(normed).view(1, -1, 1, 4).transpose(1, 2)
            if self.rope_emb is not None:
                query, key = turned(query, positions, self.rope_emb), turned(key, positions, self.rope_emb)
            attended = torch.nn.functional.scaled_dot_product_attention(
                query, key, value, is_causal=is_causal, enable_gqa=True
            )
            x = x + attention.o_proj(attended.transpose(1, 2).reshape(x.shape)) * 1.4 / 2**0.5
            x = x + layer.mlp(layer.post_attention_layernorm(x)) * 1.4 / 2**0.5
            cache.append((key, value))
        return self.norm(x), cache


class Encoder(torch.nn.Module):
    def __init__(self):
        super().__init__()
        self.inner = torch.nn.Linear(PATCH * LATENT, 5)

    def forward(self, patches):
        return self.inner(patches.flatten(2))


class Decoder(torch.nn.Module):
    """The patch is the noise, moved by the states, the patch before and the guidance."""

    in_channels = LATENT

    def __init__(self):
        super().__init__()
        self.inner, self.times = torch.nn.Linear(12, LATENT), []

    def solve_euler(self, x, t_span, mu, cond, cfg_value, use_cfg_zero_star):
        self.times.append(t_span)
        return 0.3 * x + self.inner(mu)[:, :, None] + cond.flip(-1) * cfg_value * use_cfg_zero_star


class Core(torch.nn.Module):
    """VoxCPM2 with small parts. A text is its letters, a recording as many patches as its
    path is long, and a take stops when `stop` and the states say so."""

    patch_size, _decode_chunk_size, sample_rate = PATCH, 2, 48000
    audio_start_token, ref_audio_start_token, ref_audio_end_token = 101, 103, 104
    config = SimpleNamespace(lm_config=SimpleNamespace(scale_emb=2.0, use_mup=True))

    def __init__(self, stop=-3.0):
        super().__init__()
        torch.manual_seed(0)
        self.base_lm, self.residual_lm = LanguageModel(rotary=True), LanguageModel(rotary=False)
        self.feat_encoder, self.feat_decoder = Encoder(), Decoder()
        self.enc_to_lm_proj, self.fsq_layer = torch.nn.Linear(5, WIDTH), torch.nn.Linear(WIDTH, WIDTH)
        self.lm_to_dit_proj, self.res_to_dit_proj = torch.nn.Linear(WIDTH, 6), torch.nn.Linear(WIDTH, 6)
        self.fusion_concat_proj = torch.nn.Linear(2 * WIDTH, WIDTH)
        self.stop_proj, self.stop_actn, self.stop_head = (
            torch.nn.Linear(WIDTH, WIDTH),
            torch.nn.SiLU(),
            torch.nn.Linear(WIDTH, 2),
        )
        for parameter in self.parameters():
            torch.nn.init.normal_(parameter, std=0.5)
        with torch.no_grad():
            self.stop_head.bias[1] = stop
        self.audio_vae = SimpleNamespace(
            latent_dim=LATENT,
            decode=lambda latents: latents.sum(1, keepdim=True).repeat_interleave(2, dim=-1),
        )
        self.encoded = []

    def text_tokenizer(self, text):
        return [ord(letter) % 100 for letter in text]

    def _encode_wav(self, path, padding_mode):
        self.encoded.append((path, padding_mode))
        torch.manual_seed(len(path) + len(padding_mode))
        return torch.randn(len(path), PATCH, LATENT)

    def alone(self, text, seed, limit, reference="/ref.wav", transcript="Original.", cfg_value=1.5):
        """The audio of one take by VoxCPM2's rule, reading the whole sequence at every patch."""
        words = self.text_tokenizer((transcript or "") + text)
        again, self.encoded = self.encoded, []
        first, last = self._encode_wav(reference, "right"), self._encode_wav(reference, "left")
        self.encoded = again
        tokens = [103, *[0] * len(first), 104, *words, 101, *[0] * (len(last) if transcript else 0)]
        spoken = [
            False,
            *[True] * len(first),
            False,
            *[False] * (len(words) + 1),
            *[True] * (len(last) if transcript else 0),
        ]
        zero = torch.zeros(1, PATCH, LATENT)
        patches = torch.cat(
            [zero, first, zero.expand(len(words) + 2, -1, -1), *([last] if transcript else [])]
        )
        generator, made = torch.Generator().manual_seed(seed), []
        times = torch.linspace(1, 0, 11)
        times = times + torch.cos(torch.pi / 2 * times) - 1 + times
        while True:
            every = torch.cat([patches, *made])[None]
            audio = torch.tensor([*spoken, *[True] * len(made)])[None, :, None]
            heard = self.enc_to_lm_proj(self.feat_encoder(every)) * audio
            read = self.base_lm.embed_tokens(torch.tensor([*tokens, *[0] * len(made)]))[None] * 2.0 * ~audio
            states, _ = self.base_lm(read + heard, True)
            states = torch.where(audio, self.fsq_layer(states), states)
            rest, _ = self.residual_lm(self.fusion_concat_proj(torch.cat((states, heard), dim=-1)), True)
            mu = torch.cat((self.lm_to_dit_proj(states[:, -1]), self.res_to_dit_proj(rest[:, -1])), dim=-1)
            noise = torch.randn(LATENT, PATCH, generator=generator)[None]
            made.append(
                self.feat_decoder.solve_euler(
                    noise, times, mu, every[:, -1].transpose(1, 2), cfg_value, True
                ).transpose(1, 2)
            )
            stop = self.stop_head(self.stop_actn(self.stop_proj(states[0, -1]))).argmax() == 1
            if (len(made) > 3 and stop) or len(made) >= limit:
                break
        context = last[-3:] if transcript else last[:0]
        latents = torch.cat([context, *made]).permute(2, 0, 1).flatten(1)[None]
        return self.audio_vae.decode(latents).flatten()[len(context) * 4 :], len(made)


def request(text, seed=43, transcript="Original.", reference="/ref.wav"):
    voice = Voice(reference_audio=reference, reference_text=transcript)
    return SynthesisRequest(text, "pl", voice, seed, "test")


class VoxCPMTests(unittest.TestCase):
    def setUp(self):
        voxcpm._reference.cache_clear()
        gradients = torch.no_grad()
        gradients.__enter__()
        self.addCleanup(gradients.__exit__, None, None, None)

    def batch(self, core, requests, spec=SPEC):
        with patch.object(voxcpm, "load_voxcpm", return_value=SimpleNamespace(tts_model=core)) as load:
            outputs = batch_voxcpm(spec, requests)
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        return outputs

    def test_takes_of_different_lengths_are_generated_as_alone(self):
        core = Core()
        takes = [
            ("One.", 43, "/a"),
            ("A longer text\n  here.", 44, "/ref.wav"),
            ("Mid one.", 44, "/a"),
            ("Then.", 44, "/ref.wav"),
        ]
        outputs = self.batch(
            core, [request(text, seed, reference=reference) for text, seed, reference in takes]
        )
        lengths = set()
        for (text, seed, reference), audio in zip(takes, outputs, strict=True):
            text = " ".join(text.split())
            expected, patches = core.alone(text, seed, len(text) * 6 + 10, reference)
            lengths.add(patches)
            self.assertEqual((audio.sample_rate, audio.samples.dtype), (48000, np.float32))
            np.testing.assert_allclose(audio.samples, expected.numpy(), atol=1e-4)
        self.assertGreater(len(lengths), 1)
        # A recording is encoded once for each side it is padded on.
        self.assertEqual(
            sorted(core.encoded),
            sorted((path, side) for path in ("/a", "/ref.wav") for side in ("left", "right")),
        )
        self.assertEqual(len(core.feat_decoder.times[0]), 11)

    def test_a_reference_without_text_only_clones_and_max_len_caps(self):
        core = Core()
        spec = {
            **SPEC,
            "inference": {"max_len": 5, "inference_timesteps": 4},
            "checkpoint": {"project": "tts", "id": "step-1"},
        }
        with (
            patch.object(voxcpm, "checkpoint_file", return_value="/blob.safetensors"),
            patch.object(voxcpm, "load_voxcpm", return_value=SimpleNamespace(tts_model=core)) as load,
        ):
            (audio,) = batch_voxcpm(spec, [request("Some text.", transcript=None)])
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/blob.safetensors"))
        self.assertEqual(core.encoded, [("/ref.wav", "right")])
        self.assertEqual(len(core.feat_decoder.times[0]), 5)
        expected, patches = core.alone("Some text.", 43, 5, transcript=None, cfg_value=2.0)
        if patches == 5:
            self.assertIsInstance(audio, GenerationLimitError)
        else:
            np.testing.assert_allclose(audio.samples, expected.numpy(), atol=1e-4)
        (capped,) = self.batch(
            Core(stop=-1e9), [request("Some text.")], {**SPEC, "inference": {"max_len": 5}}
        )
        self.assertIsInstance(capped, GenerationLimitError)

    def test_a_take_too_long_for_its_text_is_tried_again(self):
        # Never stopping, "x" runs to its 16 patches, more than the 6 its one token allows.
        core = Core(stop=-1e9)
        with patch.object(voxcpm, "_patches", wraps=voxcpm._patches) as patches:
            capped, _ = self.batch(core, [request("x"), request("y", 44)])
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertEqual([len(call.args[1]) for call in patches.call_args_list], [2, 2, 2])

    def test_a_take_that_fails_does_not_stop_the_others(self):
        core = Core()
        empty, good = self.batch(core, [request(" \n"), request("One.", reference="/a")])
        self.assertIsInstance(empty, ValueError)
        np.testing.assert_allclose(good.samples, core.alone("One.", 43, 34, "/a")[0].numpy(), atol=1e-4)

    def test_a_failure_of_the_device_is_raised(self):
        core = Core()
        core.audio_vae.decode = lambda latents: 1 / 0
        (failed,) = self.batch(core, [request("One.", reference="/a")])
        self.assertIsInstance(failed, ZeroDivisionError)

        def broken(latents):
            raise RuntimeError("CUDA error: device-side assert triggered")

        core.audio_vae.decode = broken
        with self.assertRaisesRegex(RuntimeError, "CUDA error"):
            self.batch(core, [request("One.", reference="/a")])

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(voxcpm, "batch_voxcpm", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_voxcpm(SPEC, request("One."))
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_voxcpm.batch, batch_voxcpm)


if __name__ == "__main__":
    unittest.main()
