import io
import json
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import soundfile

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import voxtral
from examples.speech.models.voxtral import batch_voxtral, synthesize_voxtral

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"max_tokens": 3}}


class Speech(BaseHTTPRequestHandler):
    """Takes by text: 2 samples, the 3-token cap of 1920-sample frames, nothing, and a refusal."""

    samples = {"Text 0.": 2, "Text 1.": 3840, "Text 2.": 0}
    calls = {}

    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        self.calls[body["input"]] = (self.path, body)
        if body["input"] not in self.samples:
            self.send_response(400)
            self.end_headers()
            self.wfile.write(b"Invalid speaker")
            return
        audio = io.BytesIO()
        soundfile.write(audio, np.zeros(self.samples[body["input"]], np.float32), 24000, format="WAV")
        self.send_response(200)
        self.end_headers()
        self.wfile.write(audio.getvalue())

    def log_message(self, *args):
        pass


class VoxtralTests(unittest.TestCase):
    def setUp(self):
        Speech.calls = {}
        served = ThreadingHTTPServer(("127.0.0.1", 0), Speech)
        threading.Thread(target=served.serve_forever, daemon=True).start()
        self.addCleanup(served.server_close)
        self.addCleanup(served.shutdown)
        self.address = f"http://127.0.0.1:{served.server_port}"
        self.server = SimpleNamespace(poll=lambda: None, returncode=None)

    def requests(self, count, **parameters):
        voice = Voice(parameters=parameters)
        return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_voice_and_failure(self):
        with patch.object(voxtral, "load_voxtral", return_value=(self.server, self.address)) as load:
            first, capped, empty, failed = batch_voxtral(SPEC, self.requests(4))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (24000, np.float32, 2))
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIs(type(empty), RuntimeError)
        self.assertEqual(str(failed), "Voxtral answered 400: Invalid speaker")
        self.assertEqual(
            Speech.calls["Text 1."],
            (
                "/v1/audio/speech",
                dict(input="Text 1.", voice="casual_male", response_format="wav", seed=44, max_new_tokens=3),
            ),
        )

    def test_a_named_voice_and_a_checkpoint(self):
        spec = {"model_id": "exact", "revision": "pinned", "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.object(voxtral, "checkpoint_file", return_value="/blob.safetensors") as fetch,
            patch.object(voxtral, "load_voxtral", return_value=(self.server, self.address)) as load,
        ):
            batch_voxtral(spec, self.requests(1, voice="neutral_female"))
        self.assertEqual(fetch.call_args.args, (spec,))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/blob.safetensors"))
        _, body = Speech.calls["Text 0."]
        self.assertEqual((body["voice"], body["max_new_tokens"]), ("neutral_female", 2048))

    def test_a_server_that_exited_fails_the_call(self):
        server = SimpleNamespace(poll=lambda: 1, returncode=1)
        with (
            patch.object(voxtral, "load_voxtral", return_value=(server, self.address)),
            self.assertRaisesRegex(RuntimeError, "exited with status 1"),
        ):
            batch_voxtral(SPEC, self.requests(1))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(voxtral, "batch_voxtral", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_voxtral(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_voxtral.batch, batch_voxtral)


if __name__ == "__main__":
    unittest.main()
