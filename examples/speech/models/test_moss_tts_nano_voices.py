import json
import sys
import tempfile
import unittest
from pathlib import Path
from types import ModuleType
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import moss_tts_nano_voices
from examples.speech.models.moss_tts_nano_voices import (
    batch_moss_tts_nano_voices,
    synthesize_moss_tts_nano_voices,
)
from examples.speech.models.test_moss_tts_nano import MULTINOMIAL, SPEC
from examples.speech.models.test_moss_tts_nano import Model as Cloning

VOICES = {"Ava": torch.tensor([[1, 2], [3, 4]]), "Adam": torch.tensor([[5, 6]])}


class Model(Cloning):
    """Records the frames each chunk is prompted with."""

    def build_inference_input_ids(self, text, tokenizer, mode, prompt_text, codes, device):
        self.prompts.append((text, mode, prompt_text, codes.tolist()))
        if text == "Bad.":
            raise ValueError("no such token")
        return text, True


def requests(*texts, name="Ava"):
    voice = Voice(parameters={"voice": name})
    return [SynthesisRequest(text, "en", voice, 43 + i, "test") for i, text in enumerate(texts)]


class MossTtsNanoVoicesTests(unittest.TestCase):
    def batch(self, model, takes, spec=SPEC):
        with (
            patch.object(moss_tts_nano_voices, "load_moss_tts_nano", return_value=model) as load,
            patch.object(moss_tts_nano_voices, "_voices", return_value=VOICES),
        ):
            outputs = batch_moss_tts_nano_voices(spec, takes)
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        return outputs

    def test_a_take_clones_its_voices_published_frames(self):
        model = Model()
        takes = [
            *requests("One.", "Capped.", "First.|Second.", "Silent.", "Bad."),
            *requests("One.", name="Adam"),
            *requests("One.", name="Nobody"),
            SynthesisRequest("One.", "en", Voice(), 43, "test"),
        ]
        first, capped, chunked, empty, failed, other, unknown, unnamed = self.batch(model, takes)
        self.assertEqual((first.sample_rate, first.samples.dtype), (48000, np.float32))
        np.testing.assert_allclose(first.samples, [0.3], rtol=1e-6)
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertEqual(len(chunked.samples), 5)
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        self.assertEqual(len(other.samples), 1)
        self.assertIn("no voice named 'Nobody'", str(unknown))
        self.assertIsInstance(unnamed, ValueError)
        self.assertEqual(model.prompts[0], ("One.", "voice_clone", None, [[1, 2], [3, 4]]))
        self.assertEqual(model.prompts[-1], ("One.", "voice_clone", None, [[5, 6]]))
        # No recording is read.
        self.assertEqual(model.references, [])
        ((prompts, settings),) = model.generated
        self.assertEqual(prompts, ["One.", "Capped.", "First.", "Second.", "Silent.", "One."])
        self.assertEqual(
            (settings["do_sample"], settings["audio_temperature"], settings["max_new_frames"]),
            (True, 0.6, 375),
        )
        self.assertNotIn("voice_clone_max_text_tokens", settings)

    def test_a_take_draws_the_same_alone_and_in_a_batch(self):
        together, alone = Model(), Model()
        self.batch(together, requests("One.", "First.|Second."))
        self.batch(alone, requests("One.", "First.|Second.")[1:])
        for chunk in ("First.", "Second."):
            self.assertEqual(together.draws[chunk], alone.draws[chunk])
        self.assertEqual(len({tuple(draws) for draws in together.draws.values()}), 3)
        self.assertIs(torch.multinomial, MULTINOMIAL)

    def test_a_failed_batch_runs_its_takes_one_by_one(self):
        model = Model(fails_batches=True)
        first, chunked = self.batch(model, requests("One.", "First.|Second."))
        self.assertEqual(len(first.samples), 1)
        self.assertIsInstance(chunked, RuntimeError)
        self.assertEqual([prompts for prompts, _ in model.generated], [["One."]])

    def test_the_voices_are_the_frames_of_the_pinned_manifest(self):
        manifest = {
            "builtin_voices": [
                {"voice": "Ava", "audio_file": "en_2.wav", "prompt_audio_codes": [[1, 2], [3, 4]]},
                {"voice": "Adam", "audio_file": "en_4.wav", "prompt_audio_codes": [[5, 6]]},
            ]
        }
        asked = []
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder, "manifest.json")
            path.write_text(json.dumps(manifest))
            hub = ModuleType("huggingface_hub")
            hub.hf_hub_download = lambda *args, **options: asked.append((args, options)) or str(path)
            moss_tts_nano_voices._voices.cache_clear()
            self.addCleanup(moss_tts_nano_voices._voices.cache_clear)
            with patch.dict(sys.modules, {"huggingface_hub": hub}):
                voices = moss_tts_nano_voices._voices()
                moss_tts_nano_voices._voices()
        self.assertEqual(
            {name: frames.tolist() for name, frames in voices.items()},
            {"Ava": [[1, 2], [3, 4]], "Adam": [[5, 6]]},
        )
        self.assertEqual(voices["Ava"].dtype, torch.long)
        self.assertEqual(
            asked,
            [
                (
                    ("OpenMOSS-Team/MOSS-TTS-Nano-100M-ONNX", "browser_poc_manifest.json"),
                    dict(revision="f52645cb467506d8e18e746ddd59482685b74e58"),
                )
            ],
        )

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(
                moss_tts_nano_voices, "batch_moss_tts_nano_voices", return_value=[GenerationLimitError("cap")]
            ) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_moss_tts_nano_voices(SPEC, requests("One.")[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_moss_tts_nano_voices.batch, batch_moss_tts_nano_voices)


if __name__ == "__main__":
    unittest.main()
