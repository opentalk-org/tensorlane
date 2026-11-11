import sys
import types
import unittest
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import outetts
from examples.speech.models.outetts import batch_outetts, synthesize_outetts

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"temperature": 0.3, "max_length": 4096}}
PACKAGE = {
    "outetts": types.SimpleNamespace(
        GenerationConfig=dict, SamplerConfig=dict, GenerationType=types.SimpleNamespace(CHUNKED="chunked")
    )
}


class Interface:
    """Takes of 2 samples and of nothing, then a failure."""

    def __init__(self):
        self.created, self.presets, self.calls = [], [], []

    def create_speaker(self, path, whisper_model):
        self.created.append((path, whisper_model))
        return f"speaker of {path}"

    def load_default_speaker(self, name):
        self.presets.append(name)
        return f"preset {name}"

    def generate(self, config):
        self.calls.append(dict(draw=torch.rand(1).item(), **config))
        if len(self.calls) == 3:
            raise ValueError("Requested max_length exceeds the current max_seq_length")
        return types.SimpleNamespace(audio=torch.full((1, 1, [2, 0][len(self.calls) - 1]), 0.1), sr=44100)


class OuteTtsTests(unittest.TestCase):
    def setUp(self):
        outetts._speaker.cache_clear()

    def requests(self, count, voice):
        return [SynthesisRequest(f"Text {i}.", "pl", voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_reference_and_failure(self):
        interface = Interface()
        voice = Voice(reference_audio="/ref.wav", reference_text="Original.")
        with (
            patch.dict(sys.modules, PACKAGE),
            patch.object(outetts, "load_outetts", return_value=interface) as load,
            patch.object(outetts, "_whisper", return_value="/hub/whisper/turbo.pt"),
        ):
            first, empty, failed = batch_outetts(SPEC, self.requests(3, voice))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (44100, np.float32, 2))
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        expected = []
        for seed in (43, 44, 45):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call["draw"] for call in interface.calls], expected)
        self.assertEqual(
            (interface.created, interface.presets), ([("/ref.wav", "/hub/whisper/turbo.pt")], [])
        )
        call = interface.calls[0]
        self.assertEqual(
            (call["text"], call["speaker"], call["generation_type"], call["max_length"]),
            ("Text 0.", "speaker of /ref.wav", "chunked", 4096),
        )
        self.assertEqual(
            call["sampler_config"],
            dict(temperature=0.3, repetition_penalty=1.1, top_k=40, top_p=0.9, min_p=0.05),
        )

    def test_whisper_keeps_its_weights_with_the_hub_files_and_reads_audio_without_ffmpeg(self):
        downloads = []

        def download(url, root, in_memory):
            downloads.append((url, root, in_memory))
            return f"{root}/large-v3-turbo.pt"

        whisper = types.SimpleNamespace(
            audio=types.SimpleNamespace(load_audio="runs ffmpeg"),
            _MODELS={"turbo": "https://turbo"},
            _download=download,
        )
        librosa = types.SimpleNamespace(load=lambda path, sr, mono: (f"{path} at {sr}, mono {mono}", sr))
        hub = types.SimpleNamespace(constants=types.SimpleNamespace(HF_HOME="/hub"))
        self.addCleanup(outetts._whisper.cache_clear)
        outetts._whisper.cache_clear()
        with patch.dict(sys.modules, {"whisper": whisper, "librosa": librosa, "huggingface_hub": hub}):
            self.assertEqual(outetts._whisper(), "/hub/whisper/large-v3-turbo.pt")
        self.assertEqual(downloads, [("https://turbo", "/hub/whisper", False)])
        self.assertEqual(whisper.audio.load_audio("/ref.wav"), "/ref.wav at 16000, mono True")

    def test_no_reference_is_a_preset_voice_from_a_checkpoint(self):
        interface = Interface()
        spec = {**SPEC, "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.dict(sys.modules, PACKAGE),
            patch.object(outetts, "load_outetts", return_value=interface) as load,
            patch.object(outetts, "checkpoint_file", return_value="/blob") as fetch,
        ):
            batch_outetts(
                spec, self.requests(1, Voice()) + self.requests(1, Voice(parameters={"voice": "other"}))
            )
        self.assertEqual((fetch.call_args.args, load.call_args.args), ((spec,), ("exact", "pinned", "/blob")))
        self.assertEqual((interface.created, interface.presets), ([], ["en-female-1-neutral", "other"]))
        self.assertEqual(interface.calls[0]["speaker"], "preset en-female-1-neutral")

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(outetts, "batch_outetts", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_outetts(SPEC, self.requests(1, Voice())[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_outetts.batch, batch_outetts)


if __name__ == "__main__":
    unittest.main()
