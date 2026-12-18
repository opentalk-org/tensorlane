"""Audio8 TTS Realistic 0.6B: a 601M dual-autoregressive model with its own 44.1 kHz codec,
a fine-tune of Audio8 TTS Preview 0.6B with the same code. On CUDA it runs in `Audio8Fast`'s
batched KV-cache loop; on CPU it falls back to Transformers batched generation.
"""

from pathlib import Path

from ....audio.wav import encode_wav_bytes
from ....common.runtime import GenerationLimitError, Precision, gpu_inference_guard
from ..autoregressive import decode_audio8, validate_references
from .audio8_fast import Audio8Fast


class Audio8Realistic(Audio8Fast):
    """Stateful Audio8 Realistic 0.6B op with card sampling defaults (temperature=0.8, top_p=0.95)."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: Precision = "bf16",
        max_new_tokens: int = 1024,
        temperature: float = 0.8,
        top_p: float = 0.95,
        top_k: int = 50,
        compile_step: bool = False,
    ) -> None:
        super().__init__(
            model_dir=model_dir,
            checkpoint=checkpoint,
            precision=precision,
            max_new_tokens=max_new_tokens,
            temperature=temperature,
            top_p=top_p,
            top_k=top_k,
            compile_step=compile_step,
        )

    def __call__(
        self,
        text: list[str],
        reference_audio: list[bytes | None],
        reference_text: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        if not (len(text) == len(reference_audio) == len(reference_text) == len(seed)):
            raise ValueError("Mismatched batch lengths")
        if not text:
            return []
        validate_references(reference_audio, reference_text)
        import torch

        if torch.cuda.is_available():
            return super().__call__(text, reference_audio, reference_text, seed)

        if self.model is None:
            self._load()

        model, processor = self.model, self.processor
        n = len(text)
        outputs: list[bytes | None] = [None] * n
        groups: dict[bool, list[int]] = {}
        for i in range(n):
            groups.setdefault(bool(reference_audio[i]), []).append(i)

        with gpu_inference_guard(self._device):
            for referenced, indices in groups.items():
                ordered = sorted(indices, key=lambda i: len(text[i]))
                prompt: dict[str, object] = {"text": [text[i] for i in ordered]}
                if referenced:
                    prompt["reference_codes"] = self._reference_codes([reference_audio[i] for i in ordered])
                    prompt["reference_text"] = [reference_text[i] for i in ordered]
                model._sample = _sampler([seed[i] for i in ordered], model.device)
                try:
                    inputs = {name: value.to(model.device) for name, value in processor(**prompt).items()}
                    generated = model.generate(
                        **inputs,
                        do_sample=True,
                        return_dict_in_generate=True,
                        max_new_tokens=self.max_new_tokens,
                        temperature=self.temperature,
                        top_p=self.top_p,
                        top_k=self.top_k,
                    )
                    waveforms, lengths = decode_audio8(model, generated.codes)
                finally:
                    if hasattr(model, "_sample"):
                        del model._sample
                for row, i in enumerate(ordered):
                    if not bool(generated.finished[row]):
                        raise GenerationLimitError("Audio8 reached its generation limit")
                    samples = waveforms[row, : int(lengths[row])].float().cpu().numpy()
                    outputs[i] = encode_wav_bytes(samples, int(model.config.codec_sample_rate))
        return [out for out in outputs if out is not None]


def _sampler(seeds: list[int], device):
    """The model's categorical sampler with one random stream per row, not one per batch."""
    import torch

    streams = [torch.Generator(device).manual_seed(seed) for seed in seeds]

    def sample(scores, generator=None):
        probabilities = torch.softmax(scores.float(), dim=-1)
        exp_noise = torch.stack(
            [
                torch.empty(row.shape, dtype=torch.float32, device=row.device).exponential_(generator=stream)
                for row, stream in zip(probabilities, streams, strict=True)
            ]
        ).clamp_min_(torch.finfo(torch.float32).tiny)
        return torch.argmax(probabilities / exp_noise, dim=-1)

    return sample
