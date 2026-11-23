import sys
import unittest
from unittest.mock import patch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import ming_voices, sources
from examples.speech.models.ming_voices import batch_ming_voices, synthesize_ming_voices

SPEC = {"source": "/source"}


def request(name, seed=43):
    parameters = {"voice": name} if name else {}
    return SynthesisRequest("Text.", "en", Voice(id="emma", parameters=parameters), seed, "test")


class MingVoicesTests(unittest.TestCase):
    def setUp(self):
        path = patch.object(sys, "path", list(sys.path))
        path.start()
        self.addCleanup(path.stop)

    def test_a_named_voice_is_the_ip_of_the_task_caption(self):
        with (
            patch.object(sources, "checkout", return_value="/tasks") as checkout,
            patch.object(ming_voices, "batch_ming", return_value=["emma", "george"]) as batch,
        ):
            outputs = batch_ming_voices(SPEC, [request("US_Emma"), request(None), request("UK_George", 44)])
            batch_ming_voices(SPEC, [request(None)])
            self.assertEqual(sys.path[-1], "/tasks")
            self.assertEqual(sys.path.count("/tasks"), 1)
        self.assertEqual(checkout.call_args.args, ("inclusionAI/Ming-3.0-tts", ming_voices.TASKS_COMMIT))
        self.assertEqual(outputs[::2], ["emma", "george"])
        self.assertIsInstance(outputs[1], ValueError)
        # The take without a name does not reach the model, alone or beside others.
        ((spec, sent),) = (call.args for call in batch.call_args_list)
        self.assertIs(spec, SPEC)
        self.assertEqual(
            [take.voice.parameters for take in sent],
            [
                {"ming": {"task": "IP", "controls": {"ip": "US_Emma"}}},
                {"ming": {"task": "IP", "controls": {"ip": "UK_George"}}},
            ],
        )
        self.assertEqual(
            [(take.seed, take.text, take.voice.id) for take in sent],
            [(43, "Text.", "emma"), (44, "Text.", "emma")],
        )
        self.assertIsNone(sent[0].voice.reference_audio)

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(
                ming_voices, "batch_ming_voices", return_value=[GenerationLimitError("cap")]
            ) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_ming_voices(SPEC, request("US_Emma"))
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_ming_voices.batch, batch_ming_voices)


if __name__ == "__main__":
    unittest.main()
