"""Ming checkpoint inference."""

import hashlib
from pathlib import Path

import torch

from examples.speech.benchmark.types import GenerationLimitError

from .pocket import load_mapped_weights


class _CudaFlow(torch.nn.Module):
    def __init__(self, module):
        super().__init__()
        self.module = module
        self.graphs = {}

    def forward(self, *args):
        key = tuple((tuple(value.shape), value.dtype, value.device) for value in args)
        if key not in self.graphs:
            inputs = [value.clone() for value in args]
            stream = torch.cuda.Stream()
            stream.wait_stream(torch.cuda.current_stream())
            with torch.cuda.stream(stream):
                for _ in range(3):
                    self.module(*inputs)
            torch.cuda.current_stream().wait_stream(stream)
            graph = torch.cuda.CUDAGraph()
            with torch.cuda.graph(graph):
                output = self.module(*inputs)
            self.graphs[key] = inputs, graph, output
        inputs, graph, output = self.graphs[key]
        for target, source in zip(inputs, args, strict=True):
            target.copy_(source)
        graph.replay()
        return output


class MingCheckpoint:
    def __init__(self, spec):
        from tokenizers import Tokenizer
        from traintts.modules.campplus import CAMPPlus
        from traintts.modules.ming import VAE, MingTTS

        torch.set_num_threads(spec["threads"])
        self.device = torch.device(spec.get("device", "cpu"))
        self.config = spec["training_config"]
        self.reference_texts = spec.get("reference_texts", {})
        tokenizer_path = Path(spec["tokenizer"])
        self.tokenizer_path = str(tokenizer_path)
        self.tokenizer = Tokenizer.from_file(str(tokenizer_path))
        architecture = dict(
            model=self.config["model"],
            tokenizer_sha256=hashlib.sha256(tokenizer_path.read_bytes()).hexdigest(),
        )
        with torch.device("meta"):
            self.model = MingTTS(self.config["model"])
            self.vae = VAE(self.config["vae"]).bfloat16()
        load_mapped_weights(spec["checkpoint"], self.model, architecture, "ming")
        load_mapped_weights(spec["vae"], self.vae, self.config["vae"], "ming_vae")
        self.model = self.model.to(self.device).eval().requires_grad_(False)
        dtype = torch.bfloat16 if self.device.type == "cuda" else torch.float32
        self.vae.decoder.head.window = torch.hann_window(self.vae.decoder.head.n_fft)
        self.vae = self.vae.to(self.device, dtype).eval().requires_grad_(False)
        self.vae.decoder.head.window = torch.hann_window(self.vae.decoder.head.n_fft, device=self.device)
        if any(t.is_meta for t in [*self.model.parameters(), *self.vae.parameters()]):
            raise ValueError("Ming checkpoint left unmaterialized parameters")
        if self.device.type == "cuda":
            self.model.flow = _CudaFlow(self.model.flow)
        self.campplus = CAMPPlus(spec["campplus"], spec["threads"])
        self.prompts = {}
        self.control_tokenizer = None

    @torch.inference_mode()
    def __call__(self, request):
        from traintts.train_ming import generate

        prefixes, history = (
            self._clone_prefix(request)
            if request["speaker"].get("reference_audio")
            else self._native_prefix(request)
        )
        with torch.autocast(
            device_type=self.device.type, dtype=torch.bfloat16, enabled=self.device.type == "cuda"
        ):
            torch.manual_seed(request["seed"])
            latents = generate(self.model, prefixes, history, self.config["inference"])[0]
            if len(latents) >= self.config["inference"]["max_frames"]:
                raise GenerationLimitError(
                    f"Ming reached its generation limit of {self.config['inference']['max_frames']} frames"
                )
            if len(latents) < 5:
                raise ValueError(f"Ming generation ended at {len(latents)} frames")
            audio = self.vae.decoder(latents[None]).float()[0]
        samples = len(latents) * 4 * self.config["vae"]["hop"]
        return audio[:samples].cpu().numpy(), self.config["vae"]["sample_rate"]

    @torch.inference_mode()
    def batch(self, requests):
        from traintts.train_ming import generate

        prefixes, histories, indices = [], [], []
        results = [None] * len(requests)
        for i, request in enumerate(requests):
            try:
                prefix, history = (
                    self._clone_prefix(request)
                    if request["speaker"].get("reference_audio")
                    else self._native_prefix(request)
                )
                prefixes.extend(prefix)
                histories.append(history)
                indices.append(i)
            except Exception as error:
                if "out of memory" in str(error).lower():
                    raise
                results[i] = error
        if not indices:
            return results
        settings = dict(
            self.config["inference"],
            generators=[
                torch.Generator(device=self.device).manual_seed(requests[i]["seed"]) for i in indices
            ],
        )
        with torch.autocast(
            device_type=self.device.type, dtype=torch.bfloat16, enabled=self.device.type == "cuda"
        ):
            latents = generate(self.model, prefixes, torch.cat(histories), settings)
            for i, latent in zip(indices, latents, strict=True):
                if len(latent) >= settings["max_frames"]:
                    results[i] = GenerationLimitError(
                        f"Ming reached its generation limit of {settings['max_frames']} frames"
                    )
                elif len(latent) < 5:
                    results[i] = ValueError(f"Ming generation ended at {len(latent)} frames")
                else:
                    audio = self.vae.decoder(latent[None]).float()[0]
                    samples = len(latent) * 4 * self.config["vae"]["hop"]
                    results[i] = audio[:samples].cpu().numpy(), self.config["vae"]["sample_rate"]
        return results

    def _clone_prefix(self, request):
        from traintts.data import decode_wav
        from traintts.train_ming import encode, make_ming_batch, prefixes_of

        speaker = request["speaker"]
        reference = speaker["reference_audio"]
        if reference not in self.prompts:
            waveform = decode_wav(Path(reference).read_bytes())
            self.prompts[reference] = dict(waveform=waveform)
        prompt = self.prompts[reference]
        row = dict(
            id=request["case_id"],
            text=request["text"],
            language=request["language"],
            audio=torch.zeros(1920),
            voice=prompt["waveform"],
            voice_text=self._reference_text(speaker),
        )
        data = {
            **self.config["data"],
            "max_voice_prompt_sec": max(
                self.config["data"].get("max_voice_prompt_sec", 0), len(prompt["waveform"]) / 24000
            ),
        }
        batch = make_ming_batch([row], self.tokenizer, data, torch.zeros(1, dtype=torch.bool))
        if "latents" not in prompt:
            with torch.random.fork_rng(
                devices=[self.device.index or 0] if self.device.type == "cuda" else []
            ):
                torch.manual_seed(self.config["inference"]["seed"])
                latents, mask = encode(
                    self.vae,
                    batch["voice_audio"],
                    batch["num_voice_prompt_frames"],
                    self.device,
                )
            prompt["latents"] = latents[0][mask[0]]
            prompt["speaker"] = self.campplus(prompt["waveform"], 24000)[None]
        if speaker.get("ming"):
            if speaker["ming"].get("task") != "FREEFORM":
                raise ValueError("Reference voices accept FREEFORM style instructions")
            ids, positions, latent = self._controlled_ids(
                request,
                prompt_text=self._reference_text(speaker),
                prompt_latent_steps=len(prompt["latents"]),
            )
            if len(positions) != 1 or latent < 0:
                raise ValueError("Styled reference prompt has invalid conditioning slots")
            batch["prompt_ids"] = [torch.tensor(ids[:latent], dtype=torch.long)]
            batch["slots"] = positions
        with torch.autocast(
            device_type=self.device.type, dtype=torch.bfloat16, enabled=self.device.type == "cuda"
        ):
            return prefixes_of(self.model, batch, [prompt["latents"]], prompt["speaker"], range(1))

    def _reference_text(self, speaker):
        text = speaker.get("reference_text") or self.reference_texts.get(speaker["id"])
        if not text:
            raise ValueError("Ming reference conditioning needs the active recording transcript")
        return text

    def _controlled_ids(self, request, *, prompt_text=None, prompt_latent_steps=0):
        from prompt_contract import build_input_ids, validate_tokenizer
        from transformers import PreTrainedTokenizerFast
        from tts_tasks import build_task_generation_kwargs

        speaker = request["speaker"]
        controls = speaker["ming"]
        if controls.get("task") not in ("IP", "VOICE_DESIGN", "FREEFORM"):
            raise ValueError("Unsupported native Ming voice task")
        extra = set(controls) - {"task", "controls", "instruction", "instruction_schema"}
        if extra:
            raise ValueError(f"Unknown Ming voice fields: {sorted(extra)}")
        reference = speaker.get("reference_audio")
        generated = build_task_generation_kwargs(
            **controls,
            text=request["text"],
            language_id=request["language"],
            use_zero_spk_emb=not bool(reference),
            use_spk_emb=bool(reference),
            prompt_wav_path=reference,
            prompt_text=prompt_text,
        )
        if self.control_tokenizer is None:
            self.control_tokenizer = PreTrainedTokenizerFast(tokenizer_file=self.tokenizer_path)
            validate_tokenizer(self.control_tokenizer, "dense")
        return build_input_ids(
            self.control_tokenizer,
            "dense",
            generated["prompt"],
            generated["text"],
            num_speakers=1,
            instruction=generated["instruction"],
            prompt_text=prompt_text,
            prompt_latent_steps=prompt_latent_steps,
        )

    def _native_prefix(self, request):
        ids, positions, latent = self._controlled_ids(request)
        if len(positions) != 1 or latent != -1:
            raise ValueError("Native Ming prompt unexpectedly contains acoustic conditioning")
        prefix = self.model.embed(torch.tensor(ids, device=self.device))
        prefix[positions[0]] = 0
        return [prefix.float()], torch.zeros(1, self.model.ldim, device=self.device)
