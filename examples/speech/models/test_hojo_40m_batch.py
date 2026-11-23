import unittest
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import hojo_40m_batch
from examples.speech.models.hojo_40m_batch import (
    _sample,
    _tokens,
    batch_hojo_40m_batch,
    synthesize_hojo_40m_batch,
)

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"max_new_tokens": 100}}
SAMPLING = dict(temperature=0.0, top_p=1.0, repetition_penalty=1.0)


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

    def __init__(self, provider, script):
        self.provider, self.script, self.runs = provider, script, []

    def get_providers(self):
        return [self.provider]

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
        made = [logits, np.full((1, length, 3), run), f"key {run}", f"value {run}"]
        binding.made = [SimpleNamespace(numpy=lambda value=value: value) for value in made[:2]] + made[2:]


class Model:
    _lm_logits_index, _lm_hidden_index, _lm_past_start, num_layers, speech_end_id = 0, 1, 2, 1, 4
    sample_rate = 24000
    istft = SimpleNamespace(hop_length=480)

    def __init__(self, provider="CUDAExecutionProvider", script=()):
        self.lm = Session(provider, script)

    def _prepare_inputs_embeds(self, input_ids, speaker_embeds=None, inject_speaker=False):
        return np.full((1, input_ids.shape[1], 4), 9.0 if inject_speaker else 1.0, dtype=np.float32)


RUNTIME = {"empty_lm_past": lambda layers: {"past.0.key": "no key", "past.0.value": "no value"}}


def tokens(model, **budget):
    ids = np.zeros((1, 3), dtype=np.int64)
    return _tokens(model, RUNTIME, ids, "speaker", None, **{**SAMPLING, **budget})


class Hojo40mBatchTests(unittest.TestCase):
    def test_a_take_runs_the_steps_with_the_cache_on_the_gpu_until_the_end_token(self):
        model = Model(script=[2, 3, 4])
        generated, hidden = tokens(model, max_new_tokens=9, min_new_tokens=1)
        self.assertEqual(generated.tolist(), [2, 3, 4])
        self.assertEqual(hidden[0, :, 0].tolist(), [1, 1, 1, 2, 3])
        first, second, third = model.lm.runs
        self.assertEqual(first.cpu["inputs_embeds"][0, 0, 0], 9.0)
        self.assertEqual((first.cpu["past.0.key"], first.kept), ("no key", {}))
        self.assertEqual(second.kept, {"past.0.key": "key 1", "past.0.value": "value 1"})
        self.assertEqual(third.kept, {"past.0.key": "key 2", "past.0.value": "value 2"})
        self.assertEqual(second.cpu["position_ids"].tolist(), [[3]])
        self.assertEqual(third.cpu["position_ids"].tolist(), [[4]])
        self.assertEqual(
            first.outputs,
            {"logits": "cpu", "last_hidden_state": "cpu", "present.0.key": "cuda", "present.0.value": "cuda"},
        )

    def test_the_end_token_counts_after_the_minimum_and_the_budget_ends_a_take(self):
        generated, _ = tokens(Model(script=[4, 4, 4, 4]), max_new_tokens=9, min_new_tokens=3)
        self.assertEqual(generated.tolist(), [4, 4, 4])
        generated, _ = tokens(Model(script=[2, 2, 2, 2]), max_new_tokens=2, min_new_tokens=1)
        self.assertEqual(generated.tolist(), [2, 2])

    def test_on_the_cpu_the_cache_stays_on_the_cpu(self):
        model = Model("CPUExecutionProvider", script=[4])
        tokens(model, max_new_tokens=9, min_new_tokens=1)
        self.assertEqual(set(model.lm.runs[0].outputs.values()), {"cpu"})

    def test_a_take_draws_what_numpy_seeded_with_its_seed_draws(self):
        logits = np.log(np.array([0.5, 0.3, 0.15, 0.05]))
        np.random.seed(7)
        expected = [int(np.random.choice(3, p=[0.5 / 0.95, 0.3 / 0.95, 0.15 / 0.95])) for _ in range(20)]
        random = np.random.RandomState(7)
        drawn = [
            _sample(logits, [], random, temperature=1.0, top_p=0.9, repetition_penalty=1.0) for _ in range(20)
        ]
        self.assertEqual(drawn, expected)

    def test_sampling_penalizes_spoken_tokens_and_is_greedy_without_temperature(self):
        logits = np.array([2.0, 1.9, -1.0])
        self.assertEqual(_sample(logits, [], None, temperature=0.0, top_p=1.0, repetition_penalty=1.0), 0)
        self.assertEqual(_sample(logits, [0], None, temperature=0.0, top_p=1.0, repetition_penalty=1.1), 1)

    def test_each_take_has_its_voice_seed_cap_and_failure(self):
        calls = []

        def speak(model, runtime, text, voice, seed, settings):
            calls.append((text, voice, seed, settings["max_new_tokens"], settings["temperature"]))
            if text == "Text 2.":
                raise KeyError("Unknown voice")
            return np.full((100 if text == "Text 1." else 2) * 480, 0.1)

        voice = Voice(parameters={"voice": "hojo_en_f_01"})
        requests = [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(3)]
        requests.append(SynthesisRequest("Text 3.", "en", Voice(), 46, "test"))
        with (
            patch.object(hojo_40m_batch, "load_hojo_40m_batch", return_value=(Model(), RUNTIME)) as load,
            patch.object(hojo_40m_batch, "_speak", speak),
        ):
            first, capped, failed, default = batch_hojo_40m_batch(SPEC, requests)
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual(
            (first.sample_rate, first.samples.dtype, len(first.samples)), (24000, np.float32, 960)
        )
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIsInstance(failed, KeyError)
        self.assertEqual(
            sorted(calls),
            [
                ("Text 0.", "hojo_en_f_01", 43, 100, 0.8),
                ("Text 1.", "hojo_en_f_01", 44, 100, 0.8),
                ("Text 2.", "hojo_en_f_01", 45, 100, 0.8),
                ("Text 3.", "hojo_en_m_02", 46, 100, 0.8),
            ],
        )

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(
                hojo_40m_batch, "batch_hojo_40m_batch", return_value=[GenerationLimitError("cap")]
            ) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_hojo_40m_batch(SPEC, "request")
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_hojo_40m_batch.batch, batch_hojo_40m_batch)


if __name__ == "__main__":
    unittest.main()
