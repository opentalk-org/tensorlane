"""Provider input checks that run before model loading or server startup."""

import inspect
import json
import os
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from ..models.audio.wav import encode_wav_bytes
from ..models.speech.tts.external.linnet import Linnet
from ..models.speech.tts.external.ribt import Ribt
from ..models.speech.tts.external.zonos3_mini import Zonos3Mini
from ..models.speech.tts.flow.longcat_3p5b import LongCat3p5B


class ProviderAssets(unittest.TestCase):
    def test_longcat_builtin_has_no_named_voice(self):
        catalog = Path(__file__).parents[1] / "data/providers.jsonl"
        providers = map(json.loads, catalog.read_text().splitlines())
        spec = next(row for row in providers if row["provider"] == "longcat_3p5b")
        self.assertTrue(spec["builtin_voice"])
        self.assertFalse(spec["accepts_voice"])
        model = LongCat3p5B(Path("."))
        self.assertNotIn("voice_id", inspect.signature(model).parameters)
        self.assertEqual(model([], [], []), [])

    def test_linnet_rejects_paths_and_escaping_symlinks_before_loading(self):
        with TemporaryDirectory() as folder:
            root = Path(folder)
            voices = root / "voices"
            voices.mkdir()
            outside = root / "other.npy"
            outside.touch()
            (voices / "redirect.npy").symlink_to(outside)
            model = Linnet(root)
            for name in ("../other", str(outside.with_suffix("")), "redirect"):
                with self.subTest(name=name), self.assertRaisesRegex(ValueError, "voice"):
                    model(["hello"], ["en"], [name], [17])
            with self.assertRaisesRegex(FileNotFoundError, "linnet-en-f1.npy"):
                model(["hello"], ["en"], [None], [17])

    def test_ribt_only_requires_default_recording_without_a_reference(self):
        with TemporaryDirectory() as folder, patch.dict(os.environ, PATH=folder):
            root = Path(folder)
            for name in ("acoustic", "flow", "vocoder"):
                (root / f"{name}.safetensors").touch()
            model = Ribt(root)
            with self.assertRaisesRegex(FileNotFoundError, "ref.wav"):
                model(["hello"], ["en"], [None], [17])
            clip = encode_wav_bytes([0.0, 0.1, 0.2], 24000)
            with self.assertRaisesRegex(FileNotFoundError, "ribt-tts"):
                model(["hello"], ["en"], [clip], [17])

    def test_zonos_local_server_requires_real_decoder(self):
        with (
            TemporaryDirectory() as folder,
            patch.dict(os.environ, PATH=folder, ZONOS3_FFMPEG="missing-ffmpeg"),
        ):
            model = Zonos3Mini(Path(folder))
            with self.assertRaisesRegex(FileNotFoundError, "ffmpeg"):
                model(["hello"], ["en"], [None], [None], [17])

    def test_zonos_close_invalidates_session_speakers(self):
        model = Zonos3Mini(base_url="http://localhost")
        model._voice_cache["voice"] = "previous"
        model._ref_cache.get_or_compute(b"recording", lambda _: "previous")
        model.close()
        self.assertFalse(model._voice_cache)
        self.assertEqual(model._ref_cache.get_or_compute(b"recording", lambda _: "current"), "current")
