import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

import numpy as np
import soundfile
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import auk
from examples.speech.models.auk import batch_auk, synthesize_auk

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"nfe": 16}}


class Engine:
    """Takes of 3 samples, nothing, then a failure."""

    def __init__(self):
        self.calls = []

    def generate(self, messages, **settings):
        self.calls.append(dict(messages=messages, draw=torch.rand(1).item(), **settings))
        if len(self.calls) == 3:
            raise RuntimeError("Generated latent contains NaN/Inf.")
        return torch.full((1, [3, 0][len(self.calls) - 1]), 0.1), 24000


def infer_auk():
    return {"auk": MagicMock(), "auk.infer": MagicMock(), "auk.infer.infer_auk": MagicMock()}


class AukTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        # 2 s of stereo in a file without a suffix, as the cluster hands a reference over.
        self.reference = Path(directory.name, "5f3a")
        soundfile.write(self.reference, np.full((32000, 2), 0.5, np.float32), 16000, format="WAV")

    def requests(self, count):
        voice = Voice(reference_audio=self.reference, reference_text="Orig")
        return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_reference_length_and_failure(self):
        engine = Engine()
        with patch.dict(sys.modules, infer_auk()), patch.object(auk, "load_auk", return_value=engine) as load:
            first, empty, failed = batch_auk(SPEC, self.requests(3))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (24000, np.float32, 3))
        self.assertIs(type(empty), RuntimeError)
        self.assertEqual(str(failed), "Generated latent contains NaN/Inf.")
        expected = []
        for seed in (43, 44, 45):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call["draw"] for call in engine.calls], expected)
        self.assertEqual([call["seed"] for call in engine.calls], [43, 44, 45])
        call = engine.calls[0]
        (message,) = call["messages"]
        self.assertEqual(
            message["content"],
            [
                {"type": "text", "text": "Say the following with the same voice: 'Text 0.'"},
                {"type": "audio", "audio": str(self.reference)},
            ],
        )
        waveform, rate = call["audio"]
        self.assertEqual((waveform.shape, waveform[0, 0].item(), rate), ((2, 32000), 0.5, 16000))
        self.assertEqual((call["gen_seconds"], call["nfe"], call["cfg_strength"]), (2 * 7 / 4, 16, 2.0))

    def test_loader_pins_both_revisions_and_loads_a_checkpoint(self):
        hub, safetensors, modules = MagicMock(), MagicMock(), infer_auk()
        engine = modules["auk.infer.infer_auk"].AukInfer
        linear, norm = torch.nn.Linear(2, 2), torch.nn.LayerNorm(2)
        transformer = engine.return_value.model.transformer
        transformer.to.return_value = transformer
        transformer.modules.return_value = [linear, norm]
        self.addCleanup(auk.load_auk.cache_clear)
        with tempfile.TemporaryDirectory() as directory:
            for name in ("auk_flash.safetensors", "vae.safetensors"):
                Path(directory, name).touch()
            hub.snapshot_download.side_effect = lambda repo, **kwargs: (
                directory if repo == "exact" else "/qwen"
            )
            with patch.dict(
                sys.modules, {**modules, "huggingface_hub": hub, "safetensors.torch": safetensors}
            ):
                loaded = auk.load_auk("exact", "pinned", "/row.safetensors")
        published, encoder = hub.snapshot_download.call_args_list
        self.assertEqual((published.args, published.kwargs["revision"]), (("exact",), "pinned"))
        self.assertEqual(
            (encoder.args, encoder.kwargs), ((auk.TEXT_ENCODER_ID,), {"revision": auk.TEXT_ENCODER_REVISION})
        )
        self.assertEqual(
            engine.call_args.args,
            (str(Path(directory, "config.yaml")), str(Path(directory, "auk_flash.safetensors"))),
        )
        self.assertEqual(engine.call_args.kwargs["qwen_path"], "/qwen")
        safetensors.load_file.assert_called_once_with("/row.safetensors")
        loaded.model.load_state_dict.assert_called_once_with(safetensors.load_file.return_value, strict=False)
        self.assertEqual(
            (linear.weight.dtype, linear.bias.dtype, norm.weight.dtype),
            (torch.bfloat16, torch.bfloat16, torch.float32),
        )
        self.assertEqual([call.args for call in transformer.to.call_args_list], [("cpu",), ("cpu",)])

    def test_checkpoint_of_the_spec_reaches_the_loader(self):
        with (
            patch.dict(sys.modules, infer_auk()),
            patch.object(auk, "load_auk", return_value=Engine()) as load,
            patch.object(auk, "checkpoint_file", return_value="/row.safetensors"),
        ):
            batch_auk(SPEC, self.requests(1))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/row.safetensors"))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(auk, "batch_auk", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_auk(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_auk.batch, batch_auk)


if __name__ == "__main__":
    unittest.main()
