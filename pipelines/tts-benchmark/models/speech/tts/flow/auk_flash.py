"""AuK-Flash: the 1.53B AuK distilled to 4 flow steps without guidance; the AuK code pins
that recipe for this checkpoint, so `AukFlash` does not expose ignored sampling overrides.
Its card names Chinese and English: no Polish. MIT code and weights, Qwen Research
(non-commercial) encoder. It clones the voice of a reference recording; the transcript sets
the estimated duration of the take.
"""

from pathlib import Path

from .auk import Auk, AukPrecision

__all__ = ["AukFlash"]


class AukFlash(Auk):
    """Stateful batched AuK-Flash op: distilled 4-step CFG-off AuK variant."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: AukPrecision = "bf16",
        text_encoder_dir: Path | None = None,
        max_gen_seconds: float = 60.0,
    ) -> None:
        super().__init__(
            model_dir=model_dir,
            checkpoint=checkpoint,
            precision=precision,
            text_encoder_dir=text_encoder_dir,
            nfe=4,
            cfg_strength=0.0,
            sway_sampling_coef=None,
            max_gen_seconds=max_gen_seconds,
        )

    def __call__(
        self,
        text: list[str],
        reference_audio: list[bytes],
        reference_text: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        return super().__call__(text, reference_audio, reference_text, seed)
