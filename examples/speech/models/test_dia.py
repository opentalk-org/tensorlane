import sys
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import dia
from examples.speech.models.dia import batch_dia, synthesize_dia

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"max_tokens": 13, "temperature": 1.3}}
VOICE = Voice(reference_audio="/ref.wav", reference_text="Original.")


class Model:
    """A 4-frame prompt, so 6 of the 13 tokens are left. Each row draws once from
    `torch.multinomial`; the rows give 2 samples, the 6-frame cap, nothing and 2 samples."""

    config = SimpleNamespace(delay_pattern=[0, 2], decoder_config=SimpleNamespace(num_channels=2))
    device = torch.device("cpu")

    def __init__(self, fail_batches=False):
        self.calls, self.fail_batches = [], fail_batches

    def _prepare_generation(self, text):
        return SimpleNamespace(casual_attn_mask="mask"), text

    def generate(self, text, audio_prompt, **settings):
        state, _ = self._prepare_generation(text)
        drawn = torch.multinomial(torch.full((len(text) * 2, 4), 0.25), 1).view(len(text), 2)
        self.calls.append(
            dict(text=text, prompt=audio_prompt, drawn=drawn, mask=state.casual_attn_mask[0], **settings)
        )
        if self.fail_batches and len(text) > 1:
            raise ValueError("bad batch")
        if text == ["[S1] Original. Text 3."]:
            raise ValueError("bad prompt")
        made = [
            np.full(2, 0.1, np.float32),
            np.full(6 * 512, 0.1, np.float32),
            None,
            np.full(2, 0.1, np.float32),
        ]
        return made[: len(text)] if len(text) > 1 else made[0]


class DiaTests(unittest.TestCase):
    def requests(self, count, voice=VOICE):
        return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]

    def run_batch(self, model, requests):
        with (
            patch.object(dia, "load_dia", return_value=model) as load,
            patch.object(dia, "_reference", return_value=torch.zeros(4, 2)) as reference,
            patch.dict(sys.modules, {"dia": MagicMock(), "dia.state": MagicMock()}),
        ):
            return batch_dia(SPEC, requests), load, reference

    def test_a_batch_generates_together_with_each_takes_seed_and_failure(self):
        model = Model()
        (first, capped, empty, last), load, reference = self.run_batch(model, self.requests(4))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (44100, np.float32, 2))
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIs(type(empty), RuntimeError)
        self.assertEqual(len(last.samples), 2)
        (call,) = model.calls
        self.assertEqual(call["text"], [f"[S1] Original. Text {i}." for i in range(4)])
        self.assertEqual([prompt.shape for prompt in call["prompt"]], [(4, 2)] * 4)
        self.assertEqual(reference.call_args.args, ("exact", "pinned", None, "/ref.wav"))
        self.assertEqual((call["max_tokens"], call["temperature"], call["cfg_scale"]), (13, 1.3, 4.0))
        self.assertIsNone(call["mask"])
        # A take draws the same tokens alone as in a batch, and other tokens from another seed.
        alone = Model()
        self.run_batch(alone, self.requests(2)[1:])
        self.assertEqual(alone.calls[0]["drawn"].tolist(), call["drawn"][1:2].tolist())
        self.assertEqual(len({tuple(row) for row in call["drawn"].tolist()}), 4)

    def test_a_failed_batch_runs_its_takes_one_by_one(self):
        model = Model(fail_batches=True)
        (first, second, third, failed), _, _ = self.run_batch(model, self.requests(4))
        self.assertEqual([len(call["text"]) for call in model.calls], [4, 1, 1, 1, 1])
        self.assertEqual([len(audio.samples) for audio in (first, second, third)], [2, 2, 2])
        self.assertIsInstance(failed, ValueError)

    def test_a_device_failure_is_raised(self):
        model = Model()
        model.generate = MagicMock(side_effect=RuntimeError("CUDA error: device-side assert"))
        with self.assertRaisesRegex(RuntimeError, "CUDA error"):
            self.run_batch(model, self.requests(2))

    def test_a_take_without_a_reference_has_the_whole_budget(self):
        model = Model()
        (first, kept), _, _ = self.run_batch(model, self.requests(2, Voice()))
        self.assertEqual((len(first.samples), len(kept.samples)), (2, 6 * 512))
        self.assertEqual(
            (model.calls[0]["text"][0], model.calls[0]["prompt"]), ("[S1] Text 0.", [None, None])
        )

    def test_a_row_with_a_longer_prompt_waits_for_its_first_step(self):
        draws = [dia._sampler([7, 8], waits, 5, 2, "cpu") for waits in ([0, 0], [0, 2])]
        probabilities = torch.full((4, 100), 0.01)
        together, late = ([sampler(probabilities, 1).view(2, 2) for _ in range(5)] for sampler in draws)
        self.assertEqual([step[0].tolist() for step in late], [step[0].tolist() for step in together])
        self.assertEqual([step[1].tolist() for step in late[2:]], [step[1].tolist() for step in together[:3]])

    def test_a_step_attends_to_the_frames_written_so_far(self):
        cache = SimpleNamespace(k=torch.zeros(2, 1, 5, 3), v=torch.zeros(2, 1, 5, 3))
        keys, values = dia._written(
            cache, torch.ones(2, 1, 1, 3), torch.full((2, 1, 1, 3), 2.0), torch.tensor([1])
        )
        self.assertEqual((keys.shape, values.shape), ((2, 1, 2, 3), (2, 1, 2, 3)))
        self.assertEqual(
            (cache.k[0, 0, :, 0].tolist(), cache.v[0, 0, :, 0].tolist()), ([0, 1, 0, 0, 0], [0, 2, 0, 0, 0])
        )

    def test_a_checkpoint_reaches_the_loader(self):
        with (
            patch.object(dia, "load_dia", return_value=Model()) as load,
            patch.object(dia, "checkpoint_file", return_value="/weights") as fetch,
            patch.dict(sys.modules, {"dia": MagicMock(), "dia.state": MagicMock()}),
        ):
            batch_dia(SPEC, [])
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/weights"))
        fetch.assert_called_once_with(SPEC)

    def test_the_loader_takes_the_codec_from_the_hub_at_its_revision(self):
        hub, package, codec = MagicMock(), MagicMock(), MagicMock()
        hub.hf_hub_download.side_effect = lambda repository, name, revision: (
            f"/{repository}/{revision}/{name}"
        )
        loaded = package.Dia.from_local.return_value
        modules = {"dac": codec, "dia": MagicMock(), "dia.model": package, "huggingface_hub": hub}
        self.addCleanup(dia.load_dia.cache_clear)
        with patch.dict(sys.modules, modules), patch.object(torch.cuda, "is_available", return_value=False):
            model = dia.load_dia("exact", "pinned", None)
        self.assertIs(model, loaded)
        self.assertEqual(
            package.Dia.from_local.call_args.args,
            ("/exact/pinned/config.json", "/exact/pinned/pytorch_model.bin"),
        )
        self.assertIs(package.Dia.from_local.call_args.kwargs["load_dac"], False)
        codec.DAC.load.assert_called_once_with(f"/{dia.DAC_ID}/{dia.DAC_REVISION}/weights.pth")
        self.assertIs(model.dac_model, codec.DAC.load.return_value.to.return_value.eval.return_value)
        self.assertIs(model.load_dac, True)

    def test_a_reference_without_a_suffix_is_read_and_encoded_once(self):
        import soundfile

        model, audio = MagicMock(device="cpu"), MagicMock()
        audio.functional.resample.side_effect = lambda samples, rate, target: samples
        self.addCleanup(dia._reference.cache_clear)
        with tempfile.TemporaryDirectory() as directory:
            path = f"{directory}/5f3a"
            soundfile.write(path, np.full((8, 2), 0.5, np.float32), 16000, format="WAV")
            with (
                patch.object(dia, "load_dia", return_value=model),
                patch.dict(sys.modules, {"torchaudio": audio}),
            ):
                codes = [dia._reference("exact", "pinned", None, path) for _ in range(2)]
        self.assertIs(codes[0], model._encode.return_value)
        (samples,) = model._encode.call_args.args
        self.assertEqual((samples.shape, samples[0, 0].item()), ((1, 8), 0.5))
        self.assertEqual(audio.functional.resample.call_args.args[1:], (16000, 44100))
        model._encode.assert_called_once()

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(dia, "batch_dia", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_dia(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_dia.batch, batch_dia)


if __name__ == "__main__":
    unittest.main()
