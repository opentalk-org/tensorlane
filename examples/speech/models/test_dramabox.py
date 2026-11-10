import unittest
from pathlib import Path
from unittest.mock import patch

import numpy as np
import soundfile

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import dramabox
from examples.speech.models.dramabox import batch_dramabox, synthesize_dramabox

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"cfg_scale": 3.0}}
VOICE = Voice(reference_audio=Path("/ref.wav"), reference_text="Original.")


class Server:
    """Stereo files of 3 samples, of none, then a failure."""

    def __init__(self):
        self.calls = []

    def generate_to_file(self, output, **settings):
        self.calls.append(dict(output=output, **settings))
        if len(self.calls) == 3:
            raise RuntimeError("CUDA out of memory")
        soundfile.write(
            output, np.tile([[0.5, 0.25]], ([3, 0][len(self.calls) - 1], 1)), 48000, subtype="FLOAT"
        )


class DramaBoxTests(unittest.TestCase):
    def requests(self, count, voice=VOICE):
        return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_reference_and_failure(self):
        server = Server()
        with patch.object(dramabox, "load_dramabox", return_value=server) as load:
            first, empty, failed = batch_dramabox(SPEC, self.requests(3))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype), (48000, np.float32))
        self.assertEqual(first.samples.tolist(), [0.375] * 3)
        self.assertIs(type(empty), RuntimeError)
        self.assertEqual(str(failed), "CUDA out of memory")
        self.assertEqual([call["seed"] for call in server.calls], [43, 44, 45])
        call = server.calls[0]
        self.assertEqual(
            (call["prompt"], call["voice_ref"]), ('A person speaks clearly, "Text 0."', "/ref.wav")
        )
        self.assertEqual((call["cfg_scale"], call["stg_scale"], call["denoise_ref"]), (3.0, 1.5, False))
        self.assertFalse(Path(call["output"]).exists())

    def test_a_voice_without_a_reference_is_left_to_the_prompt(self):
        server = Server()
        with patch.object(dramabox, "load_dramabox", return_value=server):
            batch_dramabox(SPEC, self.requests(1, Voice()))
        self.assertIsNone(server.calls[0]["voice_ref"])

    def test_a_checkpoint_reaches_the_loader(self):
        with (
            patch.object(dramabox, "load_dramabox", return_value=Server()) as load,
            patch.object(dramabox, "checkpoint_file", return_value="/weights") as fetch,
        ):
            batch_dramabox(SPEC, [])
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/weights"))
        fetch.assert_called_once_with(SPEC)

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(dramabox, "batch_dramabox", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_dramabox(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_dramabox.batch, batch_dramabox)


if __name__ == "__main__":
    unittest.main()
