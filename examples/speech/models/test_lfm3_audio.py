import unittest
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import lfm3_audio
from examples.speech.models.lfm3_audio import batch_lfm3_audio, synthesize_lfm3_audio

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"max_new_tokens": 6}}


class Inputs(dict):
    def to(self, device):
        return Inputs(self, device=device)


class Processor:
    def apply_chat_template(self, conversations, **options):
        return Inputs(conversations=conversations, options=options)


class Model:
    """Takes by text: 3 frames, the 6 frames of the cap, no frame, and a failure of the call."""

    device = "cpu"
    config = SimpleNamespace(num_codebooks=4, maskgit_schedule=2, audio_eos_code=9)
    lengths = {"Text 0.": 3, "Text 1.": 99, "Text 2.": 0}

    def __init__(self):
        self.calls = []
        self.frames = []
        self.model = SimpleNamespace(depth_decoder=self.scores)

    def scores(self, hidden, codes, masked):
        """Any code but the end of audio, or for a row whose hidden state is 1 only that."""
        logits = torch.zeros(len(hidden), 4, 10)
        logits[:, :, 9] = -torch.inf
        logits[hidden[:, 0] == 1] = torch.tensor([-torch.inf] * 9 + [0.0])
        return logits

    def generate(self, **settings):
        texts = [conversation[1]["content"] for conversation in settings["conversations"]]
        self.calls.append(dict(texts=texts, grad=torch.is_grad_enabled(), **settings))
        if "Text 3." in texts:
            raise ValueError("out of memory")
        frames = [[] for _ in texts]
        speaking = list(range(len(texts)))
        for step in range(settings["max_new_tokens"]):
            if not speaking:
                break
            hidden = torch.tensor([[float(step == self.lengths[texts[row]])] for row in speaking])
            history = [torch.stack(frames[row]) if frames[row] else None for row in speaking]
            options = (1.0, 5, 1.1)
            if len(speaking) == 1:
                sampled = self.sample_audio_frame(hidden[0], *options, history[0], [lambda _, s: s])[None]
            else:
                sampled = self.sample_audio_frame(hidden, *options, history, [lambda _, s: s])
            for row, codes in zip(list(speaking), sampled, strict=True):
                if (codes == 9).any():
                    speaking.remove(row)
                else:
                    frames[row].append(codes)
        self.frames.append(dict(zip(texts, frames, strict=True)))
        audio_codes = torch.full((len(texts), 4, max(map(len, frames))), -1)
        for row, taken in enumerate(frames):
            if taken:
                audio_codes[row, :, : len(taken)] = torch.stack(taken, -1)
        return SimpleNamespace(audio_codes=audio_codes, audio_lengths=torch.tensor(list(map(len, frames))))


class Codec:
    def __init__(self):
        self.decoded = []

    def decode(self, codes):
        self.decoded.append(codes)
        self.grad = torch.is_grad_enabled()
        return SimpleNamespace(audio_values=torch.full((1, 5 * codes.shape[2]), 0.1, dtype=torch.bfloat16))


def requests(count, language="pl", **parameters):
    voice = Voice(parameters=parameters)
    return [SynthesisRequest(f"Text {i}.", language, voice, 43 + i, "test") for i in range(count)]


class LFM3AudioTests(unittest.TestCase):
    def test_each_take_has_its_voice_cap_and_failure(self):
        model, codec = Model(), Codec()
        loaded = (model, Processor(), codec)
        with patch.object(lfm3_audio, "load_lfm3_audio", return_value=loaded) as load:
            first, capped, empty, failed = batch_lfm3_audio(SPEC, requests(4, voice="male"))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual(
            (first.sample_rate, first.samples.dtype, len(first.samples)), (24000, np.float32, 15)
        )
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        self.assertEqual([tuple(codes.shape) for codes in codec.decoded], [(1, 4, 3)])
        # The batch that failed as a whole runs again take by take.
        texts = [f"Text {i}." for i in range(4)]
        self.assertEqual([call["texts"] for call in model.calls], [texts, *([text] for text in texts)])
        call = model.calls[0]
        self.assertEqual(
            call["conversations"][0],
            [
                {"role": "system", "content": "Perform TTS in Polish using a male voice."},
                {"role": "user", "content": "Text 0."},
                {"role": "assistant", "content": "<|audio_start|>"},
            ],
        )
        self.assertEqual(
            (call["device"], call["grad"], call["return_dict_in_generate"]), ("cpu", False, True)
        )
        options = call["options"]
        self.assertTrue(options["continue_final_message"])
        self.assertEqual(options["processor_kwargs"], dict(padding=True, padding_side="left"))
        self.assertEqual(
            (call["max_new_tokens"], call["audio_top_k"], call["audio_temperature"]), (6, 128, 1.0)
        )
        self.assertFalse(hasattr(model, "sample_audio_frame") or codec.grad)

    def test_a_take_draws_from_its_own_seed_in_any_batch(self):
        model = Model()
        with patch.object(lfm3_audio, "load_lfm3_audio", return_value=(model, Processor(), Codec())):
            batch_lfm3_audio(SPEC, requests(3))
            batch_lfm3_audio(SPEC, requests(2)[1:])
            batch_lfm3_audio(SPEC, [replace(requests(1)[0], text="Text 1.")])
        together, alone, other_seed = (torch.stack(frames["Text 1."]) for frames in model.frames)
        self.assertEqual(tuple(together.shape), (6, 4))
        self.assertTrue(torch.equal(together, alone))
        self.assertFalse(torch.equal(together, other_seed))

    def test_default_voice_language_and_checkpoint(self):
        model = Model()
        spec = {"model_id": "exact", "revision": "pinned", "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.object(lfm3_audio, "checkpoint_file", return_value="/step-1.safetensors") as fetch,
            patch.object(lfm3_audio, "load_lfm3_audio", return_value=(model, Processor(), Codec())) as load,
        ):
            batch_lfm3_audio(spec, requests(1, "en"))
        self.assertEqual(fetch.call_args.args, (spec,))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/step-1.safetensors"))
        system = model.calls[0]["conversations"][0][0]["content"]
        self.assertEqual(system, "Perform TTS in American English using a female voice.")
        self.assertEqual(model.calls[0]["max_new_tokens"], 1024)

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(lfm3_audio, "batch_lfm3_audio", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_lfm3_audio(SPEC, requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_lfm3_audio.batch, batch_lfm3_audio)


if __name__ == "__main__":
    unittest.main()
