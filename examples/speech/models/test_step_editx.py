import sys
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import numpy as np
import soundfile
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import step_editx
from examples.speech.models.step_editx import batch_step_editx, sampled, synthesize_step_editx

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"temperature": 0.5}}


def outputs(finish_reason):
    return [SimpleNamespace(outputs=[SimpleNamespace(finish_reason=finish_reason)])]


class Model:
    """Takes of 2 samples, one stopped at the token limit, nothing, then a failure."""

    def __init__(self):
        self.calls = []

    def clone(self, **arguments):
        # As `preprocess_prompt_wav` reads the reference.
        read = sys.modules["torchaudio"].load(arguments["prompt_wav_path"])
        self.calls.append(dict(arguments, sampling=self.sampling, read=read))
        if len(self.calls) == 4:
            raise ValueError("no reference")
        self.outputs = outputs(["stop", "length", "stop"][len(self.calls) - 1])
        return torch.full((1, [2, 2, 0][len(self.calls) - 1]), 0.1, dtype=torch.bfloat16), 24000


class StepEditXTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        # Stereo in a file without a suffix, as the cluster hands a reference over.
        self.reference = f"{directory.name}/5f3a"
        soundfile.write(self.reference, np.full((8, 2), 0.5, np.float32), 16000, format="WAV")
        modules = patch.dict(sys.modules, {"torchaudio": MagicMock()})
        modules.start()
        self.addCleanup(modules.stop)

    def requests(self, count):
        voice = Voice(reference_audio=self.reference, reference_text="Original.")
        return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_reference_and_failure(self):
        model = Model()
        with patch.object(step_editx, "load_step_editx", return_value=model) as load:
            first, capped, empty, failed = batch_step_editx(SPEC, self.requests(4))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (24000, np.float32, 2))
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        self.assertEqual(
            [call["sampling"] for call in model.calls],
            [{"temperature": 0.5, "seed": seed} for seed in (43, 44, 45, 46)],
        )
        call = model.calls[0]
        self.assertEqual(
            (call["prompt_wav_path"], call["prompt_text"], call["target_text"]),
            (self.reference, "Original.", "Text 0."),
        )
        samples, rate = call["read"]
        self.assertEqual((samples.shape, samples[0, 0].item(), rate), ((2, 8), 0.5, 16000))

    def test_sampling_is_set_on_each_vllm_call_and_its_outputs_are_kept(self):
        answer, calls = outputs("length"), []

        def generate(prompts, parameters, **options):
            calls.append((prompts, vars(parameters).copy(), options))
            return answer

        read = MagicMock()
        model = sampled(SimpleNamespace(llm=SimpleNamespace(generate=generate), preprocess_prompt_wav=read))
        self.assertIs(model.preprocess_prompt_wav("/a"), model.preprocess_prompt_wav("/a"))
        model.preprocess_prompt_wav("/b")
        self.assertEqual([call.args for call in read.call_args_list], [("/a",), ("/b",)])
        model.sampling = {"temperature": 0.5, "seed": 7}
        parameters = SimpleNamespace(temperature=0.7, max_tokens=100, seed=None)
        self.assertIs(model.llm.generate(["prompt"], parameters, use_tqdm=False), answer)
        self.assertIs(model.outputs, answer)
        self.assertEqual(
            calls, [(["prompt"], {"temperature": 0.5, "max_tokens": 100, "seed": 7}, {"use_tqdm": False})]
        )

    def test_a_checkpoint_reaches_the_loader(self):
        with (
            patch.object(step_editx, "load_step_editx", return_value=Model()) as load,
            patch.object(step_editx, "checkpoint_file", return_value="/weights"),
        ):
            batch_step_editx({**SPEC, "checkpoint": {"id": "row"}}, self.requests(1))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/weights"))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(step_editx, "batch_step_editx", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_step_editx(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_step_editx.batch, batch_step_editx)


if __name__ == "__main__":
    unittest.main()
