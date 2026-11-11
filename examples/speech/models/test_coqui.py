import unittest
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import coqui
from examples.speech.models.coqui import batch_coqui, synthesize_coqui

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"temperature": 0.6}}


class Gpt:
    max_gen_mel_tokens = 102

    def generate(self, codes):
        return torch.zeros((1, codes))


class Model:
    """Takes of 2 samples, a sentence at the cap of 100 codes, two sentences of which one is
    at the cap, nothing, then a failure."""

    config = SimpleNamespace(
        audio=SimpleNamespace(output_sample_rate=2000),
        gpt_cond_len=30,
        gpt_cond_chunk_len=4,
        max_ref_len=10,
        sound_norm_refs=False,
    )

    def __init__(self):
        self.calls, self.cloned, self.gpt = [], [], Gpt()

    def clone_voice(self, reference, **settings):
        self.cloned.append((reference, settings))
        return {"gpt_conditioning_latents": f"latents of {reference}", "speaker_embedding": "embedding"}

    def inference(self, text, language, latents, embedding, **settings):
        self.calls.append(
            dict(
                text=text,
                language=language,
                voice=(latents, embedding),
                draw=torch.rand(1).item(),
                **settings,
            )
        )
        if len(self.calls) == 5:
            raise KeyError("xx")
        sentences = ([40], [100], [60, 101], [0])[len(self.calls) - 1]
        for codes in sentences:
            self.gpt.generate(codes)
        return {"wav": np.full(sum(sentences) // 20, 0.1)}


class CoquiTests(unittest.TestCase):
    def setUp(self):
        coqui._voice.cache_clear()

    def requests(self, count):
        voice = Voice(reference_audio="/ref.wav", reference_text="Original.")
        return [SynthesisRequest(f"Text {i}.", "pl", voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_reference_and_failure(self):
        model = Model()
        with patch.object(coqui, "load_coqui", return_value=model) as load:
            first, capped, split, empty, failed = batch_coqui(SPEC, self.requests(5))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (2000, np.float32, 2))
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIsInstance(split, GenerationLimitError)
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, KeyError)
        expected = []
        for seed in (43, 44, 45, 46, 47):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call["draw"] for call in model.calls], expected)
        call = model.calls[0]
        self.assertEqual(
            (call["text"], call["language"], call["voice"]),
            ("Text 0.", "pl", ("latents of /ref.wav", "embedding")),
        )
        self.assertEqual((call["temperature"], call["repetition_penalty"]), (0.6, 5.0))
        self.assertTrue(call["enable_text_splitting"])
        # The five takes share a reference, conditioned once with the model's settings.
        self.assertEqual(
            model.cloned,
            [
                (
                    "/ref.wav",
                    dict(gpt_cond_len=30, gpt_cond_chunk_len=4, max_ref_length=10, sound_norm_refs=False),
                )
            ],
        )
        self.assertEqual(model.gpt.generate.__func__, Gpt.generate)

    def test_a_take_below_the_cap_is_kept(self):
        model = Model()
        model.inference = lambda text, language, *voice, **settings: (
            model.gpt.generate(99),
            {"wav": np.full(19999, 0.1)},
        )[1]
        with patch.object(coqui, "load_coqui", return_value=model):
            (audio,) = batch_coqui(SPEC, self.requests(1))
        self.assertEqual(len(audio.samples), 19999)

    def test_a_checkpoint_reaches_the_loader(self):
        with (
            patch.object(coqui, "load_coqui", return_value=Model()) as load,
            patch.object(coqui, "checkpoint_file", return_value="/weights") as fetch,
        ):
            batch_coqui(SPEC, [])
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/weights"))
        fetch.assert_called_once_with(SPEC)

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(coqui, "batch_coqui", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_coqui(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_coqui.batch, batch_coqui)


if __name__ == "__main__":
    unittest.main()
