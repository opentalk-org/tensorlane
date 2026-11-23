import asyncio
import sys
import threading
import types
import unittest
from unittest.mock import patch

import numpy as np

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import orpheus
from examples.speech.models.orpheus import batch_orpheus, synthesize_orpheus

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"temperature": 0.4}}


def decode(tokens):
    """One 16-bit sample per token, as the package's decoder yields PCM chunks."""
    for token in tokens:
        yield np.int16([16384]).tobytes() if token == "<custom_token_7>" else b""


PACKAGES = {
    "vllm": types.SimpleNamespace(SamplingParams=dict),
    "orpheus_tts": types.SimpleNamespace(),
    "orpheus_tts.decoder": types.SimpleNamespace(tokens_decoder_sync=decode),
}


class Engine:
    """Takes of 2 tokens, the token cap, no tokens, then a failure; all running at once."""

    def __init__(self):
        self.calls, self.running, self.together = [], 0, 0

    async def generate(self, prompt, sampling_params, request_id):
        self.calls.append(dict(prompt=prompt, sampling=sampling_params, request_id=request_id))
        self.running += 1
        await asyncio.sleep(0)
        self.together = max(self.together, self.running)
        self.running -= 1
        if prompt.endswith("3."):
            raise ValueError("The prompt is longer than the context")
        text = {"0": "<custom_token_7><custom_token_7>", "1": "<custom_token_7>", "2": "<|eot|>"}[prompt[-2]]
        reason = "length" if prompt.endswith("1.") else "stop"
        yield types.SimpleNamespace(outputs=[types.SimpleNamespace(text="", finish_reason=None)])
        yield types.SimpleNamespace(outputs=[types.SimpleNamespace(text=text, finish_reason=reason)])


class Model:
    def __init__(self):
        self.engine = Engine()

    def _format_prompt(self, text, voice):
        return f"{voice}: {text}"


class OrpheusTests(unittest.TestCase):
    def setUp(self):
        self.loop = asyncio.new_event_loop()
        thread = threading.Thread(target=self.loop.run_forever, daemon=True)
        thread.start()
        self.addCleanup(self.loop.close)
        self.addCleanup(thread.join)
        self.addCleanup(self.loop.call_soon_threadsafe, self.loop.stop)

    def requests(self, count, **parameters):
        voice = Voice(parameters=parameters)
        return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_voice_length_and_failure(self):
        model = Model()
        with (
            patch.dict(sys.modules, PACKAGES),
            patch.object(orpheus, "load_orpheus", return_value=(model, self.loop)) as load,
        ):
            first, capped, empty, failed = batch_orpheus(SPEC, self.requests(4, voice="leo"))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype), (24000, np.float32))
        np.testing.assert_array_equal(first.samples, [0.5, 0.5])
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        calls = model.engine.calls
        self.assertEqual(model.engine.together, 4)
        self.assertEqual([call["sampling"]["seed"] for call in calls], [43, 44, 45, 46])
        self.assertEqual(len({call["request_id"] for call in calls}), 4)
        self.assertEqual(calls[0]["prompt"], "leo: Text 0.")
        sampling = calls[0]["sampling"]
        self.assertEqual(
            (sampling["temperature"], sampling["top_p"], sampling["max_tokens"]), (0.4, 0.8, 1200)
        )

    def test_the_default_voice_from_a_checkpoint(self):
        model = Model()
        spec = {**SPEC, "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.dict(sys.modules, PACKAGES),
            patch.object(orpheus, "load_orpheus", return_value=(model, self.loop)) as load,
            patch.object(orpheus, "checkpoint_file", return_value="/blob") as fetch,
        ):
            batch_orpheus(spec, self.requests(1))
        self.assertEqual((fetch.call_args.args, load.call_args.args), ((spec,), ("exact", "pinned", "/blob")))
        self.assertEqual(model.engine.calls[0]["prompt"], "tara: Text 0.")

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(orpheus, "batch_orpheus", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_orpheus(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_orpheus.batch, batch_orpheus)


if __name__ == "__main__":
    unittest.main()
