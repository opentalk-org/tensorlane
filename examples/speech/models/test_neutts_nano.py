import sys
import types
import unittest
from unittest.mock import patch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import neutts_nano
from examples.speech.models.neutts_nano import batch_neutts_nano, load_neutts_nano, synthesize_neutts_nano

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"top_k": 20}}


class NeuttsNanoTests(unittest.TestCase):
    def requests(self, count):
        voice = Voice(reference_audio="/ref.wav", reference_text="Original.")
        return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]

    def test_the_takes_are_those_of_neutts_air(self):
        with (
            patch.object(neutts_nano, "load_neutts_nano", return_value="tts") as load,
            patch.object(neutts_nano, "neutts_takes", return_value=["audio"]) as takes,
        ):
            self.assertEqual(batch_neutts_nano(SPEC, self.requests(1)), ["audio"])
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual(takes.call_args.args[:2], ("tts", SPEC))

    def test_the_backbone_is_the_pinned_gguf_or_the_checkpoint(self):
        calls = []

        def download(repo, filename, revision):
            calls.append((repo, filename, revision))
            return "/hub/nano.gguf"

        hub = types.SimpleNamespace(hf_hub_download=download)
        spec = {**SPEC, "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.dict(sys.modules, {"huggingface_hub": hub}),
            patch.object(neutts_nano, "neutts", side_effect=lambda model_id, backbone: backbone) as build,
            patch.object(neutts_nano, "neutts_takes", return_value=[]),
            patch.object(neutts_nano, "checkpoint_file", return_value="/blob.gguf"),
        ):
            self.assertEqual(load_neutts_nano("exact", "pinned", None), "/hub/nano.gguf")
            batch_neutts_nano(spec, [])
        self.assertEqual(calls, [("exact", "neutts-nano-Q4_0.gguf", "pinned")])
        self.assertEqual(
            [call.args for call in build.call_args_list],
            [("exact", "/hub/nano.gguf"), ("exact", "/blob.gguf")],
        )

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(
                neutts_nano, "batch_neutts_nano", return_value=[GenerationLimitError("cap")]
            ) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_neutts_nano(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_neutts_nano.batch, batch_neutts_nano)


if __name__ == "__main__":
    unittest.main()
