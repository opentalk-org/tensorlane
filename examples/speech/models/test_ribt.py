import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest.mock import patch

import numpy as np
import soundfile

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import ribt
from examples.speech.models.ribt import batch_ribt, load_ribt, synthesize_ribt

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"temp": 0.5, "shortcut": False, "rate": 1.2}}
COMMAND = ["ribt-tts", "synth", "--run", "/hub"]


class Binary:
    """`ribt-tts`: per seed a take of 2 samples (43), nothing (44), a failure (45) or a lost GPU (46)."""

    def __init__(self):
        self.calls = {}
        self.references = {}

    def run(self, command, **options):
        self.cache = options["env"]["TANG_PTX_CACHE"]
        value = dict(zip(command[4:], command[5:], strict=False))
        seed = int(value["--seed"])
        self.calls[seed] = command
        self.references[seed] = soundfile.info(value["--ref"])
        if seed == 45:
            return types.SimpleNamespace(returncode=1, stderr="loaded\nError: reference.wav: 16000 Hz\n")
        if seed == 46:
            return types.SimpleNamespace(
                returncode=101, stderr="upload: DriverError(CUDA_ERROR_OUT_OF_MEMORY)"
            )
        Path(value["--out-dir"]).mkdir()
        samples = np.full(2 if seed == 43 else 0, 0.1, dtype=np.float32)
        soundfile.write(f"{value['--out-dir']}/out_reference.wav", samples, 24000, subtype="FLOAT")
        return types.SimpleNamespace(returncode=0, stderr="")


class RibtTests(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.voice = f"{folder.name}/ref.wav"
        self.reference = f"{folder.name}/speaker.wav"
        soundfile.write(self.voice, np.zeros(240, dtype=np.float32), 24000)
        soundfile.write(self.reference, np.zeros(1600, dtype=np.float32), 16000)

    def requests(self, count, voice=None):
        voice = voice or Voice(reference_audio=self.reference, reference_text="Original.")
        return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]

    def run_batch(self, spec, requests, checkpoint=None):
        binary = Binary()
        with (
            patch.object(ribt, "load_ribt", return_value=(COMMAND, self.voice)) as load,
            patch.object(ribt, "checkpoint_file", return_value=checkpoint),
            patch("subprocess.run", binary.run),
        ):
            return binary, load, batch_ribt(spec, requests)

    def test_each_take_has_its_seed_reference_and_failure(self):
        binary, load, (first, empty, failed) = self.run_batch(SPEC, self.requests(3))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (24000, np.float32, 2))
        self.assertIs(type(empty), RuntimeError)
        self.assertIn("16000 Hz", str(failed))
        command = binary.calls[43]
        self.assertEqual(command[:4], COMMAND)
        settings = ["--nfe", "1", "--temp", "0.5", "--pitch", "1", "--accent", "minnesota", "--rate", "1.2"]
        self.assertEqual(command[4:14], settings)
        self.assertEqual(command[16:20], ["--seed", "43", "--text", "Text 0."])
        self.assertEqual(sorted(binary.calls), [43, 44, 45])
        self.assertTrue(Path(binary.cache).is_dir())
        reference = binary.references[43]
        self.assertEqual((reference.samplerate, reference.frames, reference.subtype), (24000, 2400, "PCM_16"))

    def test_a_lost_gpu_fails_the_batch(self):
        with self.assertRaisesRegex(ribt.DeviceError, "CUDA_ERROR_OUT_OF_MEMORY"):
            self.run_batch(SPEC, self.requests(4))

    def test_without_a_reference_the_published_voice_speaks(self):
        spec = {"model_id": "exact", "revision": "pinned"}
        binary, load, _ = self.run_batch(spec, self.requests(1, Voice()), "/step.safetensors")
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/step.safetensors"))
        command = binary.calls[43]
        self.assertEqual(command[4:8], ["--nfe", "1", "--shortcut", "--temp"])
        self.assertEqual(command[command.index("--ref") + 1], self.voice)

    def test_a_checkpoint_replaces_the_acoustic_weights(self):
        hub = types.SimpleNamespace(snapshot_download=lambda *args, **pinned: "/hub")
        with patch.dict(sys.modules, {"huggingface_hub": hub}):
            published, voice = load_ribt.__wrapped__("exact", "pinned", None)
            replaced, _ = load_ribt.__wrapped__("exact", "pinned", "/step.safetensors")
        self.assertEqual(published[:6], [*COMMAND, "--ckpt", "acoustic.safetensors"])
        self.assertEqual(
            published[6:], ["--flow", "/hub/flow.safetensors", "--voc", "/hub/vocoder.safetensors"]
        )
        self.assertEqual((replaced[5], voice), ("/step.safetensors", "/hub/ref.wav"))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(ribt, "batch_ribt", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_ribt(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_ribt.batch, batch_ribt)


if __name__ == "__main__":
    unittest.main()
