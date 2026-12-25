"""Convert Ming voice controls to tokenizer input IDs and latent positions."""

import json


def _parse_controls(voice_str: str | None) -> dict[str, object]:
    if not voice_str:
        return {}
    return json.loads(voice_str)


def _controlled_ids(
    ming,
    item_text: str,
    item_lang: str,
    controls: dict[str, object],
    *,
    has_reference: bool,
    prompt_text: str | None = None,
    prompt_latent_steps: int = 0,
):
    from prompt_contract import build_input_ids, validate_tokenizer
    from transformers import PreTrainedTokenizerFast
    from tts_tasks import build_task_generation_kwargs

    if controls.get("task") not in ("IP", "VOICE_DESIGN", "FREEFORM"):
        raise ValueError("Unsupported native Ming voice task")
    extra = set(controls) - {"task", "controls", "instruction", "instruction_schema"}
    if extra:
        raise ValueError(f"Unknown Ming voice fields: {sorted(extra)}")
    generated = build_task_generation_kwargs(
        **controls,
        text=item_text,
        language_id=item_lang,
        use_zero_spk_emb=not has_reference,
        use_spk_emb=has_reference,
        prompt_wav_path="reference.wav" if has_reference else None,
        prompt_text=prompt_text,
    )
    if ming.control_tokenizer is None:
        ming.control_tokenizer = PreTrainedTokenizerFast(tokenizer_file=ming.tokenizer_path)
        validate_tokenizer(ming.control_tokenizer, "dense")
    return build_input_ids(
        ming.control_tokenizer,
        "dense",
        generated["prompt"],
        generated["text"],
        num_speakers=1,
        instruction=generated["instruction"],
        prompt_text=prompt_text,
        prompt_latent_steps=prompt_latent_steps,
    )
