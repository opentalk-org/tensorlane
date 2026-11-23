import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np

from examples.speech.benchmark.types import SynthesisRequest, Voice
from examples.speech.models import elevenlabs
from examples.speech.models.elevenlabs import batch_elevenlabs

SPEC = {"model_id": "eleven_v3"}


class Service:
    """Speaks two samples per take, fails the text "fail", and rate-limits the first call."""

    def __init__(self, voices=()):
        self.voices, self.calls, self.limited = list(voices), [], False

    def request(self, method, url, **kwargs):
        self.calls.append((method, url.removeprefix(elevenlabs.API), kwargs))
        if not self.limited:
            self.limited = True
            return SimpleNamespace(status_code=429, ok=False, text="slow down")
        if url.endswith("/v2/voices"):
            return self.reply(dict(voices=self.voices))
        if url.endswith("/v1/voices/add"):
            self.voices.append(dict(name=kwargs["data"]["name"], voice_id="new"))
            return self.reply(dict(voice_id="new"))
        if kwargs["json"]["text"] == "fail":
            return SimpleNamespace(status_code=400, ok=False, text="bad text")
        return SimpleNamespace(status_code=200, ok=True, content=np.array([16384, -32768], "<i2").tobytes())

    @staticmethod
    def reply(body):
        return SimpleNamespace(status_code=200, ok=True, json=lambda: body)


class ElevenLabsTests(unittest.TestCase):
    def setUp(self):
        elevenlabs.cloned_voice.cache_clear()
        recording = tempfile.NamedTemporaryFile(suffix=".wav")
        recording.write(b"voice")
        recording.flush()
        self.addCleanup(recording.close)
        self.clone = Voice(reference_audio=recording.name)

    def run_takes(self, service, requests):
        with patch.object(elevenlabs, "session", return_value=service), patch("time.sleep"):
            return batch_elevenlabs(SPEC, requests)

    def test_takes_carry_seed_language_and_voice(self):
        service = Service()
        built_in = Voice(parameters={"voice": "premade"})
        audio, failed, cloned = self.run_takes(
            service,
            [
                SynthesisRequest("Hello.", "en", built_in, 3, "a"),
                SynthesisRequest("fail", "pl", built_in, 4, "b"),
                SynthesisRequest("Dzień dobry.", "pl", self.clone, 5, "c"),
            ],
        )
        self.assertEqual((audio.sample_rate, audio.samples.tolist()), (24000, [0.5, -1.0]))
        self.assertIn("400 bad text", str(failed))
        self.assertEqual(cloned.samples.dtype, np.float32)
        spoken = {
            c[2]["json"]["text"]: (c[1].split("?")[0], c[2]["json"]) for c in service.calls if "json" in c[2]
        }
        self.assertEqual(
            spoken["Hello."],
            (
                "/v1/text-to-speech/premade",
                dict(text="Hello.", model_id="eleven_v3", language_code="en", seed=3),
            ),
        )
        self.assertEqual(spoken["Dzień dobry."][0], "/v1/text-to-speech/new")

    def test_a_recording_is_cloned_once_and_found_again(self):
        service = Service()
        self.run_takes(service, [SynthesisRequest(f"Text {i}.", "en", self.clone, i, "a") for i in range(3)])
        self.assertEqual(sum(c[1] == "/v1/voices/add" for c in service.calls), 1)
        name = service.voices[0]["name"]
        self.assertRegex(name, r"^fg-[0-9a-f]{12}$")
        elevenlabs.cloned_voice.cache_clear()
        again = Service([dict(name=name, voice_id="kept")])
        self.run_takes(again, [SynthesisRequest("Text.", "en", self.clone, 0, "a")])
        self.assertFalse(any(c[1] == "/v1/voices/add" for c in again.calls))
        self.assertTrue(any(c[1].startswith("/v1/text-to-speech/kept") for c in again.calls))


if __name__ == "__main__":
    unittest.main()
