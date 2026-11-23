import unittest
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import moss_tts_nano
from examples.speech.models.moss_tts_nano import batch_moss_tts_nano, synthesize_moss_tts_nano

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"audio_temperature": 0.6}}
MULTINOMIAL = torch.multinomial
# Frames each chunk generates: one, the cap, two chunks of a text, nothing.
FRAMES = {"One.": 1, "Capped.": 375, "First.": 2, "Second.": 3, "Silent.": 0}


class Model:
    """Chunks are split at `|`; a row's audio is its number of frames, as stereo samples."""

    device = "cpu"
    config = SimpleNamespace(n_vq=2)

    def __init__(self, fails_batches=False):
        self.fails_batches = fails_batches
        self.prompts, self.generated, self.references, self.draws = [], [], [], {}

    def _load_text_tokenizer(self):
        return "tokenizer"

    def _load_audio_tokenizer(self, device):
        return "codec"

    def _resolve_audio_tokenizer_sample_rate(self, codec):
        return 48000

    def _resolve_audio_tokenizer_channels(self, codec):
        return 2

    def _load_reference_audio(self, path, sample_rate, channels):
        self.references.append((path, sample_rate, channels))
        return torch.zeros((2, 4)), sample_rate

    def _call_audio_encode(self, codec, waveform, sample_rate):
        return "encoded"

    def _normalize_audio_codes(self, encoded):
        return torch.zeros((3, 2), dtype=torch.long)

    def _split_text_into_best_sentences(self, tokenizer, text, max_tokens):
        return text.split("|")

    def build_inference_input_ids(self, text, tokenizer, mode, prompt_text, codes, device):
        if text == "Bad.":
            raise ValueError("no such token")
        self.prompts.append((text, mode, prompt_text, codes is None))
        return text, True

    def _left_pad_inference_batch(self, prompts, masks, device):
        return prompts, masks

    def generate(self, prompts, mask, **settings):
        if self.fails_batches and len(prompts) > 1:
            raise RuntimeError("Non-finite audio logits during generation")
        self.generated.append((list(prompts), settings))
        penalized = self._apply_repetition_penalty(
            logits=torch.ones((len(prompts), 4)), previous_token_ids=None, repetition_penalty=1.2
        )
        assert penalized.shape == (len(prompts), 4)
        for _ in range(2):
            drawn = torch.multinomial(torch.full((len(prompts), 1000), 0.001), num_samples=1)
            for text, token in zip(prompts, drawn, strict=True):
                self.draws.setdefault(text, []).append(int(token))
        return SimpleNamespace(audio_token_ids=[torch.zeros((FRAMES[text], 2)) for text in prompts])

    def _apply_repetition_penalty(self, logits, previous_token_ids, repetition_penalty):
        raise AssertionError("the model's loop over the rows ran")

    def _trim_generated_audio_token_ids(self, row, channels):
        return row

    def _decode_audio_token_ids_to_waveform(
        self, audio_tokenizer, audio_token_ids, target_sample_rate, effective_nq, resolved_device
    ):
        frames = len(audio_token_ids)
        return torch.tensor([[0.2] * frames, [0.4] * frames]), target_sample_rate

    def _concat_voice_clone_waveform_chunks(self, waveforms, chunks, sample_rate):
        return torch.cat(waveforms, dim=-1)


class MossTtsNanoTests(unittest.TestCase):
    def setUp(self):
        moss_tts_nano._reference.cache_clear()

    def requests(self, *texts, reference="/ref.wav"):
        voice = Voice(reference_audio=reference, reference_text="Original.")
        return [SynthesisRequest(text, "pl", voice, 43 + i, "test") for i, text in enumerate(texts)]

    def test_takes_generate_as_one_batch_with_their_own_failures(self):
        model = Model()
        with patch.object(moss_tts_nano, "load_moss_tts_nano", return_value=model) as load:
            first, capped, chunked, empty, failed = batch_moss_tts_nano(
                SPEC, self.requests("One.", "Capped.", "First.|Second.", "Silent.", "Bad.")
            )
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype), (48000, np.float32))
        np.testing.assert_allclose(first.samples, [0.3], rtol=1e-6)
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertEqual(len(chunked.samples), 5)
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        ((prompts, settings),) = model.generated
        self.assertEqual(prompts, ["One.", "Capped.", "First.", "Second.", "Silent."])
        self.assertEqual(
            (settings["do_sample"], settings["audio_temperature"], settings["max_new_frames"]),
            (True, 0.6, 375),
        )
        self.assertNotIn("voice_clone_max_text_tokens", settings)
        self.assertEqual(model.prompts[0], ("One.", "voice_clone", None, False))
        # The five takes share one reference, encoded once at the codec's rate and channels.
        self.assertEqual(model.references, [("/ref.wav", 48000, 2)])

    def test_a_take_draws_the_same_alone_and_in_a_batch(self):
        together, alone = Model(), Model()
        with patch.object(moss_tts_nano, "load_moss_tts_nano", return_value=together):
            batch_moss_tts_nano(SPEC, self.requests("One.", "First.|Second."))
        with patch.object(moss_tts_nano, "load_moss_tts_nano", return_value=alone):
            batch_moss_tts_nano(SPEC, self.requests("One.", "First.|Second.")[1:])
        for chunk in ("First.", "Second."):
            self.assertEqual(together.draws[chunk], alone.draws[chunk])
        self.assertEqual(len({tuple(draws) for draws in together.draws.values()}), 3)
        self.assertIs(torch.multinomial, MULTINOMIAL)

    def test_the_repetition_penalty_is_the_models_for_every_row(self):
        logits = torch.tensor([[2.0, -2.0, 4.0, -4.0], [2.0, -2.0, 4.0, -4.0]])
        # Row 0 has spoken tokens 0 and 1; row 1 token 3, then finished: 1024 is the padding id.
        history = torch.tensor([[0, 1, 0], [3, 1024, 1024]])
        penalized = moss_tts_nano._repetition_penalty(logits, history, 2.0)
        self.assertEqual(penalized.tolist(), [[1.0, -4.0, 4.0, -4.0], [2.0, -2.0, 4.0, -8.0]])
        self.assertIs(moss_tts_nano._repetition_penalty(logits, None, 2.0), logits)
        self.assertIs(moss_tts_nano._repetition_penalty(logits, history, 1.0), logits)

    def test_a_failed_batch_runs_its_takes_one_by_one(self):
        model = Model(fails_batches=True)
        with patch.object(moss_tts_nano, "load_moss_tts_nano", return_value=model):
            first, chunked = batch_moss_tts_nano(SPEC, self.requests("One.", "First.|Second."))
        self.assertEqual(len(first.samples), 1)
        self.assertIsInstance(chunked, RuntimeError)
        self.assertEqual([prompts for prompts, _ in model.generated], [["One."]])

    def test_no_reference_is_plain_synthesis_from_a_checkpoint(self):
        model = Model()
        spec = {**SPEC, "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.object(moss_tts_nano, "load_moss_tts_nano", return_value=model) as load,
            patch.object(moss_tts_nano, "checkpoint_file", return_value="/blob") as fetch,
        ):
            batch_moss_tts_nano(spec, self.requests("One.|Second.", reference=None))
        self.assertEqual((fetch.call_args.args, load.call_args.args), ((spec,), ("exact", "pinned", "/blob")))
        self.assertEqual(model.prompts, [("One.|Second.", "continuation", None, True)])
        self.assertEqual(model.references, [])

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(
                moss_tts_nano, "batch_moss_tts_nano", return_value=[GenerationLimitError("cap")]
            ) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_moss_tts_nano(SPEC, self.requests("One.")[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_moss_tts_nano.batch, batch_moss_tts_nano)


if __name__ == "__main__":
    unittest.main()
