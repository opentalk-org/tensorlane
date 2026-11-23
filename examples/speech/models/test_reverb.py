import sys
import types
import unittest
from dataclasses import dataclass, replace
from unittest.mock import patch

import torch

from examples.speech.benchmark.types import SynthesisRequest, Voice
from examples.speech.models import reverb

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"steps": 4}}


@dataclass(frozen=True)
class Config:
    steps: int = 8


@dataclass
class Prompt:
    ids: torch.Tensor
    reference: torch.Tensor
    frames: int
    seed: int


class Speaker:
    codes = torch.zeros(8, 5, dtype=torch.long)
    text = "reference words"
    pace_frames = 5


class Codec:
    def decode(self, codes):
        # One sample per frame, of the frame's first code.
        return types.SimpleNamespace(audio_values=codes[:, :1].float())


class Model:
    """Texts with "|" speak in two pieces; the text "broken" fails to prepare."""

    sample_rate = 10
    sampler = Config()
    device = "cpu"
    codec = Codec()

    def __init__(self):
        self.sampled = []

    def tokenizer(self, prompt, return_tensors):
        return types.SimpleNamespace(input_ids=torch.zeros(1, 3, dtype=torch.long))

    def voice(self, audio, text, language):
        return Speaker()

    def preset_voice(self, name):
        return Speaker()

    def _sample(self, prompts, config):
        self.sampled.append((config, [p.seed for p in prompts]))
        return [torch.full((8, p.frames), p.seed) for p in prompts]


def prepare_text(text, language):
    if text == "broken":
        raise ValueError("cannot verbalize")
    return text


PACKAGE = {
    "reverb_tts.tts": types.SimpleNamespace(
        LONGEST=30.0, PIECE=15.0, FRAME_RATE=25, END_CUT=0.0, _prompt=lambda part, ref, lang: part
    ),
    "reverb_tts.audio": types.SimpleNamespace(trim_silence=lambda audio, rate: audio),
    "reverb_tts.sampler": types.SimpleNamespace(Prompt=Prompt),
    "reverb_tts.text": types.SimpleNamespace(
        estimate_frames=lambda part, ref, frames: 3,
        prepare_text=prepare_text,
        split_text=lambda words, ref, frames, longest, piece: words.split("|"),
    ),
}
PACKAGE["reverb_tts"] = types.SimpleNamespace(tts=PACKAGE["reverb_tts.tts"])


class ReverbTests(unittest.TestCase):
    def run_batch(self, texts):
        model = Model()
        voice = Voice(reference_audio="/ref.wav", reference_text="reference words")
        requests = [
            SynthesisRequest(text=t, language="pl", voice=voice, seed=seed, case_id=str(seed))
            for seed, t in zip((7, 40, 90), texts, strict=False)
        ]
        with patch.dict(sys.modules, PACKAGE), patch.object(reverb, "load_reverb", return_value=model):
            reverb.voice_of.cache_clear()
            return model, reverb.batch_reverb(SPEC, requests)

    def test_each_take_samples_from_its_own_seed_whatever_its_batch(self):
        model, takes = self.run_batch(["one", "two|three", "four"])
        config, seeds = model.sampled[0]
        self.assertEqual(config, replace(Config(), steps=4))
        self.assertEqual(seeds, [7, 40, 41, 90], "the pieces of a take get consecutive seeds")
        self.assertEqual(takes[1].samples.tolist(), [40.0] * 3 + [41.0] * 3, "pieces are joined in order")
        _, alone = self.run_batch(["two|three"])
        self.assertEqual(alone[0].samples.tolist(), [7.0] * 3 + [8.0] * 3)

    def test_a_take_that_fails_leaves_the_others(self):
        _, takes = self.run_batch(["one", "broken", "four"])
        self.assertIsInstance(takes[1], ValueError)
        self.assertEqual(takes[0].samples.tolist(), [7.0] * 3)
        self.assertEqual(takes[2].samples.tolist(), [90.0] * 3)


if __name__ == "__main__":
    unittest.main()
