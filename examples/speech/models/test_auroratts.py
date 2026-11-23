import sys
import unittest
from unittest.mock import MagicMock, patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import auroratts
from examples.speech.models.auroratts import batch_auroratts, synthesize_auroratts

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"speed": 1.2}}


class Model:
    """Takes of 3 samples, nothing, then a failure."""

    def __init__(self):
        self.calls = []

    def synthesize(self, text, **settings):
        self.calls.append(dict(text=text, draw=torch.rand(1).item(), **settings))
        if len(self.calls) == 3:
            raise IndexError("list index out of range")
        return np.full([3, 0][len(self.calls) - 1], 0.1), 22050


class AuroraTTSTests(unittest.TestCase):
    def requests(self, count):
        return [SynthesisRequest(f"Text {i}.", "en", Voice(), 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_settings_and_failure(self):
        model = Model()
        with patch.object(auroratts, "load_auroratts", return_value=model) as load:
            first, empty, failed = batch_auroratts(SPEC, self.requests(3))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (22050, np.float32, 3))
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, IndexError)
        expected = []
        for seed in (43, 44, 45):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call["draw"] for call in model.calls], expected)
        self.assertEqual(model.calls[0], dict(text="Text 0.", draw=expected[0], speed=1.2, pitch_shift=0.0))

    def test_loader_pins_the_revision_and_loads_a_checkpoint(self):
        hub, transformers, safetensors = MagicMock(), MagicMock(), MagicMock()
        hub.snapshot_download.return_value = "/snapshot"
        model = transformers.AutoModel.from_pretrained.return_value.eval.return_value.to.return_value
        modules = {"huggingface_hub": hub, "transformers": transformers, "safetensors.torch": safetensors}
        self.addCleanup(auroratts.load_auroratts.cache_clear)
        with (
            patch.dict(sys.modules, modules),
            patch.object(auroratts, "checkpoint_file", return_value="/row.safetensors"),
        ):
            model.synthesize.return_value = (np.zeros(2), 22050)
            batch_auroratts(SPEC, self.requests(1))
        self.assertEqual(hub.snapshot_download.call_args.args, ("exact",))
        self.assertEqual(hub.snapshot_download.call_args.kwargs["revision"], "pinned")
        self.assertEqual(transformers.AutoModel.from_pretrained.call_args.args, ("/snapshot",))
        safetensors.load_file.assert_called_once_with("/row.safetensors")
        model.load_state_dict.assert_called_once_with(safetensors.load_file.return_value)

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(auroratts, "batch_auroratts", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_auroratts(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_auroratts.batch, batch_auroratts)


if __name__ == "__main__":
    unittest.main()
