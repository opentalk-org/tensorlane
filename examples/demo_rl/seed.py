"""Seed editable root tables (`seed_queries`, `gold_eval`, `rl_prompts`) for demo_rl."""

from __future__ import annotations

import os
from typing import TypedDict

from ops_data import make_wav_bytes

import fieldgraph as fg


class SeedQueryRow(TypedDict):
    id: str
    query: str
    language: str
    max_clips: int


class GoldEvalRow(TypedDict):
    id: str
    audio: bytes
    reference: str
    speaker_id: str
    domain: str


class RlPromptRow(TypedDict):
    id: str
    prompt: str
    expected_keywords: list[str]
    difficulty: float


def seed_project(store: str | None = None) -> None:
    """Populate `seed_queries`, `gold_eval` (with real 16kHz WAVs), and `rl_prompts`."""
    resolved_store = store or os.environ.get("FG_STORE", "./.fg_demo_rl")
    p = fg.project("demo_rl", store=resolved_store)

    queries: list[SeedQueryRow] = [
        SeedQueryRow(id="q_01", query="distributed speech pipeline", language="en", max_clips=3),
        SeedQueryRow(id="q_02", query="online grpo reward learning", language="en", max_clips=3),
        SeedQueryRow(id="q_03", query="voice activity segmentation", language="en", max_clips=2),
    ]

    gold_rows: list[GoldEvalRow] = [
        GoldEvalRow(
            id="eval_01",
            audio=make_wav_bytes(261.63, 1.0, noise_amp=0.015, seed=101),
            reference="Fieldgraph streams typed Arrow batches across distributed workers.",
            speaker_id="eval_spk_01",
            domain="systems",
        ),
        GoldEvalRow(
            id="eval_02",
            audio=make_wav_bytes(329.63, 1.1, noise_amp=0.02, seed=102),
            reference="Voice activity detection splits long recordings into clean utterances.",
            speaker_id="eval_spk_02",
            domain="speech",
        ),
        GoldEvalRow(
            id="eval_03",
            audio=make_wav_bytes(392.00, 1.2, noise_amp=0.018, seed=103),
            reference="Group relative policy optimization stabilizes online reward learning.",
            speaker_id="eval_spk_03",
            domain="rl",
        ),
    ]

    prompts: list[RlPromptRow] = [
        RlPromptRow(
            id="p_01",
            prompt="Explain how Fieldgraph avoids recomputing unchanged audio segments.",
            expected_keywords=["cache", "per-cell", "op-key", "deterministic"],
            difficulty=0.45,
        ),
        RlPromptRow(
            id="p_02",
            prompt="Describe how GRPO normalizes rewards within a candidate group.",
            expected_keywords=["group", "mean", "advantage", "policy"],
            difficulty=0.65,
        ),
        RlPromptRow(
            id="p_03",
            prompt="Why do version tags help reproduce speech model evaluations?",
            expected_keywords=["snapshot", "immutable", "eval-v1", "reproducible"],
            difficulty=0.55,
        ),
    ]

    lane = str(pathlib.Path(__file__).with_name("dev.trun"))
    p.append(lane, "seed_queries", queries)
    p.append(lane, "gold_eval", gold_rows)
    p.append(lane, "rl_prompts", prompts)
    print(
        f"Seeded demo_rl at {resolved_store}: "
        f"{len(queries)} queries, {len(gold_rows)} gold_eval WAVs, {len(prompts)} rl_prompts."
    )


if __name__ == "__main__":
    seed_project()
