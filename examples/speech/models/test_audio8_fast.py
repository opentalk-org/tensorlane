import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import audio8_fast
from examples.speech.models.audio8_fast import batch_audio8_fast, synthesize_audio8_fast

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"max_new_tokens": 4}}
FAST_ARKTTS = """
def load_model(path, device=None):
    import unittest.mock
    return unittest.mock.MagicMock(path=path, device=device), "processor"


class FastArktts:
    def __init__(self, model, **settings):
        self.model, self.settings, self.graph = model, settings, None
"""


class Generator:
    """Takes of 2 frames, 4 frames without a stop (the cap), 0 frames, then a failure."""

    def __init__(self):
        self.calls, self.graph = [], None

    def capture_graph(self, prompt, mask):
        torch.rand(3)
        self.graph = (prompt, mask)

    def generate(self, prompt, mask):
        self.calls.append(dict(prompt=prompt, mask=mask, draw=torch.rand(1).item()))
        if len(self.calls) == 4:
            raise ValueError("reference_text is required when reference_audio is given")
        self.finished = torch.tensor([len(self.calls) != 2])
        return [2, 4, 0][len(self.calls) - 1]


def decode_audio(frames):
    return torch.full((1, 12), 0.1), torch.tensor([frames * 3])


class Audio8FastTests(unittest.TestCase):
    def requests(self, count):
        voice = Voice(reference_audio="/ref.wav", reference_text="Original.")
        return [SynthesisRequest(f"Text {i}.", "pl", voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_reference_and_failure(self):
        fast = SimpleNamespace(build_prompt=lambda model, processor, text, **reference: (text, reference))
        model = SimpleNamespace(decode_audio=decode_audio, config=SimpleNamespace(codec_sample_rate=44100))
        generator = Generator()
        with (
            patch.object(audio8_fast, "load_audio8_fast", return_value=(fast, model, "processor")) as load,
            patch.object(audio8_fast, "_generator", return_value=generator) as compiled,
        ):
            first, capped, empty, failed = batch_audio8_fast(SPEC, self.requests(4))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        settings = (("max_new_tokens", 4), ("temperature", 0.7), ("top_k", 50), ("top_p", 0.9))
        self.assertEqual(compiled.call_args.args, ("exact", "pinned", None, settings))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (44100, np.float32, 6))
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        expected = []
        for seed in (43, 44, 45, 46):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call["draw"] for call in generator.calls], expected)
        self.assertEqual(generator.graph[0], "Text 0.")
        self.assertEqual(
            (generator.calls[0]["prompt"], generator.calls[0]["mask"]),
            ("Text 0.", dict(reference_audio="/ref.wav", reference_text="Original.")),
        )

    def test_loader_runs_the_pinned_code_on_the_pinned_weights(self):
        hub, safetensors = MagicMock(), MagicMock()
        hub.snapshot_download.return_value = "/snapshot"
        self.addCleanup(audio8_fast.load_audio8_fast.cache_clear)
        self.addCleanup(audio8_fast._generator.cache_clear)
        with tempfile.TemporaryDirectory() as directory:
            hub.hf_hub_download.return_value = str(Path(directory, "fast_arktts.py"))
            Path(hub.hf_hub_download.return_value).write_text(FAST_ARKTTS)
            with patch.dict(sys.modules, {"huggingface_hub": hub, "safetensors.torch": safetensors}):
                fast, model, processor = audio8_fast.load_audio8_fast("exact", "pinned", "/row.safetensors")
                generator = audio8_fast._generator("exact", "pinned", "/row.safetensors", (("top_k", 20),))
        self.assertEqual(
            (hub.hf_hub_download.call_args.args, hub.hf_hub_download.call_args.kwargs),
            ((audio8_fast.CODE_ID, "fast_arktts.py"), {"revision": audio8_fast.CODE_REVISION}),
        )
        self.assertEqual(
            (hub.snapshot_download.call_args.args, hub.snapshot_download.call_args.kwargs),
            (("exact",), {"revision": "pinned"}),
        )
        self.assertEqual((model.path, processor), ("/snapshot", "processor"))
        model.load_state_dict.assert_called_once_with(safetensors.load_file.return_value)
        safetensors.load_file.assert_called_once_with("/row.safetensors")
        self.assertIsInstance(generator, fast.FastArktts)
        self.assertEqual((generator.model, generator.settings, generator.graph), (model, {"top_k": 20}, None))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(
                audio8_fast, "batch_audio8_fast", return_value=[GenerationLimitError("cap")]
            ) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_audio8_fast(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_audio8_fast.batch, batch_audio8_fast)


if __name__ == "__main__":
    unittest.main()
