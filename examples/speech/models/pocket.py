"""Strict inference for the training-format Pocket checkpoints and their vocabulary."""

import hashlib
import importlib.util
import json
from pathlib import Path

import torch

from examples.speech.benchmark.types import GenerationLimitError


def load_mapped_weights(path, module, architecture, name):
    saved = torch.load(path, map_location="cpu", weights_only=True, mmap=True)
    if set(saved) != {"format", "architecture", "name", "state"}:
        raise ValueError("Not a training-format weights asset")
    if saved["format"] != 1 or saved["architecture"] != architecture or saved["name"] != name:
        raise ValueError("Checkpoint architecture or format differs")
    expected, state = module.state_dict(), saved["state"]
    if set(expected) != set(state):
        raise ValueError("Checkpoint parameter keys differ")
    for key, value in expected.items():
        if value.shape != state[key].shape or value.dtype != state[key].dtype:
            raise ValueError(f"Checkpoint tensor shape or dtype differs: {key}")
    module.load_state_dict(state, strict=True, assign=True)


class PocketCheckpoint:
    def __init__(self, spec):
        from phonemizer.backend import EspeakBackend
        from phonemizer.backend.espeak.wrapper import EspeakWrapper
        from traintts.modules.flow_lm import build_flow_lm
        from traintts.modules.mimi import build_mimi

        torch.set_num_threads(spec["threads"])
        self.config = json.loads(Path(spec["training_config"]).read_text())["app"]
        overrides = spec.get("inference", {})
        if set(overrides) - set(self.config["inference"]):
            raise ValueError("Unknown Pocket inference settings")
        self.config["inference"].update(overrides)
        vocab_path = Path(spec["vocabulary"])
        self.vocabulary = json.loads(vocab_path.read_text())
        architecture = dict(
            model=self.config["model"], vocabulary_sha256=hashlib.sha256(vocab_path.read_bytes()).hexdigest()
        )
        self.model = build_flow_lm(self.config["model"])
        load_mapped_weights(spec["checkpoint"], self.model, architecture, "pocket")
        self.mimi = build_mimi(self.config["mimi"])
        load_mapped_weights(spec["mimi"], self.mimi, self.config["mimi"], "mimi")
        self.device = torch.device(spec.get("device", "cpu"))
        self.model = self.model.to(self.device).eval().requires_grad_(False)
        self.mimi = self.mimi.to(self.device).eval().requires_grad_(False)
        EspeakWrapper.set_library(spec["espeak_library"])
        self.phonemizers = {
            lang: EspeakBackend(
                code, preserve_punctuation=True, with_stress=True, tie=True, language_switch="remove-flags"
            )
            for lang, code in (("pl", "pl"), ("en", "en-us"))
        }
        module_spec = importlib.util.spec_from_file_location(
            "checkpoint_phonemizer", Path(spec["source"]) / "scripts/build_pocket_ft.py"
        )
        helpers = importlib.util.module_from_spec(module_spec)
        module_spec.loader.exec_module(helpers)
        self.phonemize = helpers.phonemize
        self.voices = {}
        self.prompts = {}
        self.ratio = round(self.mimi.encoder_frame_rate / self.mimi.frame_rate)

    @torch.no_grad()
    def _prepare(self, request):
        from traintts.data import decode_wav, make_pocket_batch
        from traintts.train_pocket import encode_batch, prompt_styles

        phonemes = self.phonemize(self.phonemizers[request["language"]], request["text"])
        unknown = set(phonemes) - set(self.vocabulary["symbols"])
        if unknown:
            raise ValueError(f"Phonemes outside checkpoint vocabulary: {sorted(unknown)}")
        reference = request["speaker"]["reference_audio"]
        if reference not in self.voices:
            self.voices[reference] = decode_wav(Path(reference).read_bytes())
        row = dict(
            id=request["case_id"],
            text=request["text"],
            phon=phonemes,
            language=request["language"],
            audio=torch.zeros(1920),
            voice=self.voices[reference],
        )
        batch = make_pocket_batch(
            [row],
            self.vocabulary,
            self.config["data"] | {"max_voice_prompt_sec": 10.0},
            torch.zeros(1),
            torch.zeros(1, dtype=torch.bool),
            torch.ones(1, dtype=torch.bool),
        )
        if reference not in self.prompts:
            _, _, latents, lengths = encode_batch(self.mimi, batch, self.device)
            voices = [latents[b, : int(n)] for b, n in enumerate(lengths)]
            self.prompts[reference] = (voices, prompt_styles(self.model, voices))
        voices, styles = self.prompts[reference]
        return batch, voices[0], styles

    @torch.no_grad()
    def __call__(self, request):
        result = self.batch([request])[0]
        if isinstance(result, Exception):
            raise result
        return result

    @torch.no_grad()
    def batch(self, requests):
        from traintts.modules.flow_lm import init_states
        from traintts.train_pocket import generate

        results, prepared, indices = [None] * len(requests), [], []
        for i, request in enumerate(requests):
            try:
                prepared.append(self._prepare(request))
                indices.append(i)
            except Exception as error:
                if "out of memory" in str(error).lower():
                    raise
                results[i] = error
        if not indices:
            return results
        settings = self.config["inference"]
        latents = generate(
            self.model,
            [row[0]["text_tokens"][0] for row in prepared],
            torch.cat([row[0]["language"] for row in prepared]),
            torch.cat([row[0]["modality"] for row in prepared]),
            [row[1] for row in prepared],
            torch.cat([row[2] for row in prepared]),
            settings["max_frames"],
            settings["temperature"],
            settings["n_steps"],
            settings["cfg_coef"],
            settings["voice_cfg_coef"],
            settings["eos_threshold"],
            settings["eos_countdown"],
            generators=[
                torch.Generator(device=self.device).manual_seed(requests[i]["seed"]) for i in indices
            ],
        )
        for i, latent in zip(indices, latents, strict=True):
            if len(latent) >= settings["max_frames"]:
                results[i] = GenerationLimitError(
                    f"Pocket reached its generation limit of {settings['max_frames']} frames"
                )
            elif len(latent) < 8:
                results[i] = ValueError(
                    f"Generation ended at {len(latent)} frames; valid range is 8..{settings['max_frames'] - 1}"
                )
            else:
                state = init_states(self.mimi, 1, (len(latent) + 8) * self.ratio)
                audio = self.mimi.decode_from_latent(latent[None], state)[0, 0].float().cpu().numpy()
                results[i] = audio, self.mimi.sample_rate
        return results
