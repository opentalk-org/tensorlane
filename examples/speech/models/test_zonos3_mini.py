import json
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import numpy as np
import soundfile

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import zonos3_mini
from examples.speech.models.zonos3_mini import batch_zonos3_mini, synthesize_zonos3_mini

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"max_tokens": 12}}
FRAME = 2940


class Server:
    """Text 0 is one frame, text 1 the 2 frames a 12-row budget leaves, text 2 nothing, text 3 a refusal."""

    def __init__(self):
        self.calls = []
        self.returncode = None

    def poll(self):
        return self.returncode

    def __call__(self, method, route, body=None):
        self.calls.append((method, route, body))
        if route == "/v2/speakers" and method == "POST":
            return json.dumps({"id": "session_" + body["speaker_audio_name"]}).encode()
        if route == "/v2/speakers":
            names = ["English/Wyatt_en-American_M_1.ogg", "German/Liesel_de_F_1.mp3", None]
            return json.dumps(
                {"speakers": [{"id": f"default_{i}", "original_name": n} for i, n in enumerate(names)]}
            ).encode()
        take = int(body["text"][5])
        if take == 3:
            raise OSError("HTTP Error 400: Bad Request")
        return np.full([FRAME, 2 * FRAME, 0][take], 0.5, dtype="<f4").tobytes()

    def bodies(self):
        return sorted(
            (body for _, route, body in self.calls if route == "/v2/generate"), key=lambda body: body["seed"]
        )


class Zonos3MiniTests(unittest.TestCase):
    def requests(self, count, language="en", **voice):
        return [
            SynthesisRequest(f"Text {i}.", language, Voice(**voice), 43 + i, "test") for i in range(count)
        ]

    def test_each_take_has_its_seed_reference_and_failure(self):
        server = Server()
        with tempfile.TemporaryDirectory() as folder:
            reference = Path(folder, "ref.wav")
            reference.write_bytes(b"clip")
            with patch.object(zonos3_mini, "load_zonos3_mini", return_value=(server, server)) as load:
                first, capped, empty, failed = batch_zonos3_mini(
                    SPEC, self.requests(4, reference_audio=reference)
                )
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual(
            (first.sample_rate, first.samples.dtype, len(first.samples)), (44100, np.float32, FRAME)
        )
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, OSError)
        uploads = [
            body for method, route, body in server.calls if (method, route) == ("POST", "/v2/speakers")
        ]
        self.assertEqual(uploads, [{"speaker_audio_base64": "Y2xpcA==", "speaker_audio_name": "ref.wav"}])
        bodies = server.bodies()
        self.assertEqual(
            [(body["text"], body["seed"]) for body in bodies], [(f"Text {i}.", 43 + i) for i in range(4)]
        )
        body = bodies[0]
        self.assertEqual((body["speaker_embedding_id"], body["language"]), ("session_ref.wav", "en_us"))
        self.assertEqual((body["stream"], body["format"], body["speaker_mode"]), (False, "pcm", "reference"))
        self.assertEqual(
            (body["max_tokens"], body["temperature"], body["topk"], body["top_p"]), (12, 0.75, 80, 0.69)
        )

    def test_default_voices_an_unknown_one_and_a_checkpoint(self):
        spec = {"model_id": "exact", "revision": "pinned", "checkpoint": {"project": "tts", "id": "step-1"}}
        server = Server()
        requests = [
            *self.requests(1),
            *self.requests(1, language="de", parameters={"voice": "Liesel_de_F_1"}),
            *self.requests(1, parameters={"voice": "Nobody"}),
        ]
        with (
            patch.object(zonos3_mini, "checkpoint_file", return_value="/blob.gguf") as fetch,
            patch.object(zonos3_mini, "load_zonos3_mini", return_value=(server, server)) as load,
        ):
            first, second, unknown = batch_zonos3_mini(spec, requests)
        self.assertEqual(fetch.call_args.args, (spec,))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/blob.gguf"))
        self.assertEqual((len(first.samples), len(second.samples)), (FRAME, FRAME))
        self.assertIsInstance(unknown, ValueError)
        voices = [
            (body["speaker_embedding_id"], body["language"], body["max_tokens"]) for body in server.bodies()
        ]
        self.assertEqual(sorted(voices), [("default_0", "en_us", 2000), ("default_1", "de", 2000)])

    def test_a_dead_server_fails_the_batch(self):
        server = Server()
        server.returncode = -6
        with (
            patch.object(zonos3_mini, "load_zonos3_mini", return_value=(server, server)),
            self.assertRaisesRegex(RuntimeError, "exited with status -6"),
        ):
            batch_zonos3_mini(SPEC, self.requests(2))

    def test_the_decoder_reads_a_recording_as_the_server_asks_ffmpeg(self):
        with tempfile.TemporaryDirectory() as folder:
            # Stereo at 22.05 kHz, in a file without a suffix.
            soundfile.write(f"{folder}/clip", np.full((22050, 2), 0.25, np.float32), 22050, format="WAV")
            asked = ["-nostdin", "-v", "error", "-i", f"{folder}/clip", "-ac", "1", "-ar", "44100"]
            pcm = subprocess.run(
                [zonos3_mini._decoder(), *asked, "-t", "60", "-f", "f32le", "-"],
                capture_output=True,
                check=True,
            ).stdout
            cut = subprocess.run(
                [zonos3_mini._decoder(), *asked, "-t", "0.5", "-f", "f32le", "-"],
                capture_output=True,
                check=True,
            ).stdout
        samples = np.frombuffer(pcm, "<f4")
        self.assertEqual((len(samples), len(cut)), (44100, 22050 * 4))
        self.assertAlmostEqual(float(samples[22050]), 0.25, places=3)

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(
                zonos3_mini, "batch_zonos3_mini", return_value=[GenerationLimitError("cap")]
            ) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_zonos3_mini(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_zonos3_mini.batch, batch_zonos3_mini)


if __name__ == "__main__":
    unittest.main()
