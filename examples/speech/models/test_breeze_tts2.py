import io
import sys
import tarfile
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import breeze_tts2
from examples.speech.models.breeze_tts2 import batch_breeze_tts2, synthesize_breeze_tts2

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"max_new_tokens": 4, "guidance_scale": 4.0}}


class Runtime:
    """Takes of 3 frames, 4 frames (the cap), no chunk, then a failure; 2 samples a frame."""

    sample_rate = 24000

    def __init__(self):
        self.calls = []

    def iter_audio_chunks(self, inputs, request_id):
        self.calls.append(dict(inputs=inputs, request_id=request_id, draw=torch.rand(1).item()))
        if len(self.calls) == 4:
            raise RuntimeError("fast streaming requires a CUDA device")
        frames = [3, 4, 0][len(self.calls) - 1]
        for count in (2, frames - 2) if frames else ():
            yield SimpleNamespace(audio=np.full(count * 2, 0.1, dtype=np.float32), codec_frames=count)


def templates():
    module = MagicMock()
    module.get_template.side_effect = lambda name: name
    module.prepare_inputs.side_effect = lambda *loaded, **guidance: (loaded, guidance)
    return {"breeze_infer": MagicMock(), "breeze_infer.templates": module}


class BreezeTTS2Tests(unittest.TestCase):
    def requests(self, count, reference="/ref.wav"):
        voice = Voice(reference_audio=reference, reference_text="Original.")
        return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, f"case-{i}") for i in range(count)]

    def run_batch(self, requests):
        runtime = Runtime()
        with (
            patch.dict(sys.modules, templates()),
            patch.object(
                breeze_tts2, "load_breeze_tts2", return_value=("tokenizer", "model", "codec")
            ) as load,
            patch.object(breeze_tts2, "_runtime", return_value=runtime) as build,
        ):
            return runtime, load, build, batch_breeze_tts2(SPEC, requests)

    def test_each_take_has_its_seed_reference_and_failure(self):
        runtime, load, build, (first, capped, empty, failed) = self.run_batch(self.requests(4))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        settings = (("max_new_tokens", 4), ("max_seq_len", 2048), ("repetition_penalty", 1.1))
        self.assertEqual(build.call_args.args, ("exact", "pinned", None, settings))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (24000, np.float32, 6))
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIs(type(empty), RuntimeError)
        self.assertEqual(str(failed), "fast streaming requires a CUDA device")
        expected = []
        for seed in (43, 44, 45, 46):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call["draw"] for call in runtime.calls], expected)
        loaded, guidance = runtime.calls[0]["inputs"]
        prompt = {
            "id": "case-0",
            "text": "Text 0.",
            "speaker": "S0",
            "instruction": "Speak clearly and naturally.",
            "ref_audio_path": "/ref.wav",
            "ref_text": "Original.",
        }
        self.assertEqual(loaded, ("tokenizer", "codec", "model", [prompt], "ref_edit_tata"))
        self.assertEqual(guidance, dict(guidance_scale=4.0, guidance_scale_ref=None, guidance_scale_ins=None))
        self.assertEqual(runtime.calls[0]["request_id"], "case-0")

    def test_a_take_without_a_reference_uses_the_instruction_template(self):
        runtime, _, _, _ = self.run_batch(self.requests(1, reference=None))
        (_, _, _, (prompt,), template), _ = runtime.calls[0]["inputs"]
        self.assertEqual((template, "ref_audio_path" in prompt), ("tts_instruction", False))

    def test_checkpoint_of_the_spec_reaches_the_loader_and_the_runtime(self):
        with patch.object(breeze_tts2, "checkpoint_file", return_value="/row.safetensors"):
            _, load, build, _ = self.run_batch(self.requests(1))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/row.safetensors"))
        self.assertEqual(build.call_args.args[:3], ("exact", "pinned", "/row.safetensors"))

    def test_loader_pins_the_revision_and_loads_a_checkpoint(self):
        hub, breeze, config, codec, safetensors = (
            MagicMock(),
            MagicMock(),
            MagicMock(),
            MagicMock(),
            MagicMock(),
        )
        hub.snapshot_download.return_value = "/snapshot"
        modules = {
            "huggingface_hub": hub,
            "breeze_infer": MagicMock(),
            "breeze_infer.runtime": MagicMock(),
            "models": MagicMock(),
            "models.breeze": breeze,
            "models.breeze_config": config,
            "qwen_tts": codec,
            "transformers": MagicMock(),
            "safetensors.torch": safetensors,
        }
        self.addCleanup(breeze_tts2.load_breeze_tts2.cache_clear)
        with (
            patch.dict(sys.modules, modules),
            patch.object(sys, "path", list(sys.path)),
            patch.object(breeze_tts2, "_source", return_value=Path("/source")),
        ):
            _, model, _ = breeze_tts2.load_breeze_tts2("exact", "pinned", "/row.safetensors")
            self.assertEqual(sys.path[0], "/source")
        self.assertEqual(
            (hub.snapshot_download.call_args.args, hub.snapshot_download.call_args.kwargs),
            (("exact",), {"revision": "pinned"}),
        )
        loaded = breeze.BreezeForConditionalGeneration.from_pretrained
        self.assertIs(model, loaded.return_value)
        self.assertEqual(loaded.call_args.args, (Path("/snapshot"),))
        published = config.BreezeConfig.from_pretrained.return_value
        self.assertIs(loaded.call_args.kwargs["config"], published)
        self.assertEqual(published.text_encoder_config.preferred_attn_implementation, "sdpa")
        model.load_state_dict.assert_called_once_with(safetensors.load_file.return_value)
        self.assertEqual(
            codec.Qwen3TTSTokenizer.from_pretrained.call_args.args, ("/snapshot/audio_tokenizer",)
        )

    def test_source_is_the_pinned_archive_unpacked_once(self):
        name = f"breeze-tts-{breeze_tts2.CODE_REVISION}/infer.py"
        packed = io.BytesIO()
        with tarfile.open(fileobj=packed, mode="w:gz") as archive:
            member = tarfile.TarInfo(name)
            member.size = 4
            archive.addfile(member, io.BytesIO(b"pass"))
        response = MagicMock()
        response.__enter__.return_value.read.return_value = packed.getvalue()
        with (
            tempfile.TemporaryDirectory() as home,
            patch("pathlib.Path.home", return_value=Path(home)),
            patch("urllib.request.urlopen", return_value=response) as urlopen,
        ):
            root = breeze_tts2._source()
            self.assertEqual((root / "infer.py").read_text(), "pass")
            self.assertEqual(breeze_tts2._source(), root)
        urlopen.assert_called_once_with(
            f"https://codeload.github.com/breezeblue-ai/breeze-tts/tar.gz/{breeze_tts2.CODE_REVISION}"
        )

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(
                breeze_tts2, "batch_breeze_tts2", return_value=[GenerationLimitError("cap")]
            ) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_breeze_tts2(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_breeze_tts2.batch, batch_breeze_tts2)


if __name__ == "__main__":
    unittest.main()
