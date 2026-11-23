import unittest
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import hojo_80m
from examples.speech.models.hojo_80m import (
    _tokens_on_gpu,
    batch_hojo_80m,
    load_hojo_80m,
    synthesize_hojo_80m,
)

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"max_new_tokens": 100}}


class Model:
    """A take of 2 hops, then the 100-token cap."""

    sample_rate = 24000
    istft = SimpleNamespace(hop_length=480)

    def __init__(self):
        self.calls = []

    def generate(self, text, **settings):
        self.calls.append(dict(text=text, **settings))
        return np.full([2, 100][len(self.calls) - 1] * 480, 0.1)


def _sample_next_token(row, generated_ids, **sampling):
    return int(row.argmax())


class Binding:
    def __init__(self):
        self.cpu, self.kept, self.outputs = {}, {}, {}

    def bind_cpu_input(self, name, value):
        self.cpu[name] = value

    def bind_ortvalue_input(self, name, value):
        self.kept[name] = value

    def bind_output(self, name, device):
        self.outputs[name] = device

    def get_outputs(self):
        return self.made


class Session:
    """A language model of one layer that speaks the tokens of `script`, one per run."""

    def __init__(self, provider, script=()):
        self.provider, self.script, self.runs = provider, script, []

    def get_providers(self):
        return [self.provider, "CPUExecutionProvider"]

    def get_outputs(self):
        names = ("logits", "last_hidden_state", "present.0.key", "present.0.value")
        return [SimpleNamespace(name=name) for name in names]

    def io_binding(self):
        return Binding()

    def run_with_iobinding(self, binding):
        self.runs.append(binding)
        run, length = len(self.runs), binding.cpu["inputs_embeds"].shape[1]
        logits = np.zeros((1, length, 5))
        logits[0, -1, self.script[run - 1]] = 1.0
        hidden = np.full((1, length, 3), run)
        made = [logits, hidden, f"key {run}", f"value {run}"]
        binding.made = [SimpleNamespace(numpy=lambda value=value: value) for value in made[:2]] + made[2:]


class Runtime:
    """The runtime's model: its language model, and encoders that count their calls."""

    _lm_logits_index, _lm_hidden_index, _lm_past_start, num_layers, speech_end_id = 0, 1, 2, 1, 4
    token_embedding = np.arange(20.0).reshape(5, 4)

    def __init__(self, provider, script=()):
        self.lm, self.encoded = Session(provider, script), []

    def generate(self, text, **settings):
        return _sample_next_token

    def _generate_coarse_tokens(self, input_ids, **settings):
        return "the runtime's loop"

    def _encode_ref_codes(self, path):
        self.encoded.append(("codes", path))

    def _encode_speaker(self, path):
        self.encoded.append(("speaker", path))


class Hojo80mTests(unittest.TestCase):
    def requests(self, count):
        voice = Voice(reference_audio="/ref.wav", reference_text="Original.")
        return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]

    def test_the_takes_are_the_40m_code_with_the_reference(self):
        model = Model()
        spec = {**SPEC, "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.object(hojo_80m, "load_hojo_80m", return_value=model) as load,
            patch.object(hojo_80m, "checkpoint_file", return_value="/weights.onnx"),
        ):
            first, capped = batch_hojo_80m(spec, self.requests(2))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/weights.onnx"))
        self.assertEqual(
            (first.sample_rate, first.samples.dtype, len(first.samples)), (24000, np.float32, 960)
        )
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertEqual([call["seed"] for call in model.calls], [43, 44])
        call = model.calls[0]
        self.assertEqual(
            (call["text"], call["prompt_speech"], call["prompt_text"]), ("Text 0.", "/ref.wav", "Original.")
        )
        self.assertEqual((call["max_new_tokens"], call["temperature"]), (100, 0.8))

    def test_the_loader_reads_the_80m_runtime_and_encodes_a_reference_once(self):
        load_hojo_80m.cache_clear()
        model = Runtime("CPUExecutionProvider")
        with patch.object(hojo_80m, "hojo_model", return_value=model) as runtime:
            self.assertIs(load_hojo_80m("exact", "pinned", None), model)
        self.assertEqual(runtime.call_args.args, ("Hojo-TTS-Light-80M", "exact", "pinned", None))
        for path in ("/a.wav", "/a.wav", "/b.wav"):
            model._encode_ref_codes(path)
            model._encode_speaker(path)
        self.assertEqual(
            model.encoded,
            [("codes", "/a.wav"), ("speaker", "/a.wav"), ("codes", "/b.wav"), ("speaker", "/b.wav")],
        )
        self.assertEqual(model._generate_coarse_tokens(None), "the runtime's loop")

    def test_on_cuda_the_cache_of_the_language_model_stays_on_the_gpu(self):
        load_hojo_80m.cache_clear()
        # Token 4 ends the speech, but not before `min_new_tokens`.
        model = Runtime("CUDAExecutionProvider", script=(0, 4, 2, 4, 1))
        with patch.object(hojo_80m, "hojo_model", return_value=model):
            load_hojo_80m("exact", "pinned", None)
        tokens, hidden = model._generate_coarse_tokens(
            np.array([[1, 2, 3]]), max_new_tokens=9, min_new_tokens=3, temperature=0.8
        )
        self.assertEqual(tokens.tolist(), [0, 4, 2, 4])
        self.assertEqual(hidden[0, :, 0].tolist(), [1, 1, 1, 2, 3, 4])
        prefill, second, third, fourth = model.lm.runs
        self.assertEqual(prefill.cpu["position_ids"].tolist(), [[0, 1, 2]])
        np.testing.assert_array_equal(prefill.cpu["inputs_embeds"], model.token_embedding[[[1, 2, 3]]])
        self.assertEqual(prefill.cpu["past_key_values.0.key"].shape, (1, 1, 0, 128))
        self.assertEqual(prefill.kept, {})
        self.assertEqual(
            prefill.outputs,
            {"logits": "cpu", "last_hidden_state": "cpu", "present.0.key": "cuda", "present.0.value": "cuda"},
        )
        self.assertEqual(
            [run.cpu["position_ids"].tolist() for run in (second, third, fourth)], [[[3]], [[4]], [[5]]]
        )
        np.testing.assert_array_equal(third.cpu["inputs_embeds"], model.token_embedding[[[4]]])
        self.assertEqual(third.kept, {"past_key_values.0.key": "key 2", "past_key_values.0.value": "value 2"})

    def test_the_gpu_loop_stops_at_the_token_cap(self):
        model = Runtime("CUDAExecutionProvider", script=(0, 1, 2, 3))
        tokens, hidden = _tokens_on_gpu(model, _sample_next_token)(
            np.array([[1]]), max_new_tokens=2, min_new_tokens=1
        )
        self.assertEqual((tokens.tolist(), hidden.shape), ([0, 1], (1, 2, 3)))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(hojo_80m, "batch_hojo_80m", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_hojo_80m(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_hojo_80m.batch, batch_hojo_80m)


if __name__ == "__main__":
    unittest.main()
