"""Listeners' votes from the rating server's state, as rows of the editable tables `ratings` (votes
on takes of a pair) and `check_votes` (votes on the takes of one failure, from the checks and threshold pages).

The rating page (`rating/`) stores each Preselect vote with its time, and each Review vote and note
under the take; the server's journal (`journal.jsonl`) holds the time of every change. A vote's
page version is the one the page served when it was cast: `page_starts` holds the time (ms since
the epoch) from which each version after the first served. A page opened before a deploy keeps its
version, so a vote whose reasons that version lacks gets the latest earlier version that has them.
"""

import json
from datetime import UTC, datetime
from pathlib import Path

from .failures import FAILURES, PAGES


def _review_times(journal: Path) -> dict[str, int]:
    """The time (ms) of the last journal change of each Review vote; changes without a time are left out."""
    times = {}
    for line in journal.read_text().splitlines():
        entry = json.loads(line)
        if not entry.get("at"):
            continue
        at = int(datetime.fromisoformat(entry["at"]).replace(tzinfo=UTC).timestamp() * 1000)
        for op in entry["ops"]:
            path = op["p"]
            if path[0] != "reviews" or len(path) < 2:
                continue
            if len(path) >= 4:
                times[path[3]] = at
            elif isinstance(op.get("v"), dict):
                for take in op["v"].get("takes", {}):
                    times[take] = at
    return times


def rating_rows(state: Path, journal: Path, page_starts: list[int]) -> list[dict]:
    """One row per vote: `id` "<stage>:<take>", the take, its voice, the verdict ("v" kept, "x"
    rejected), the reasons, the take's note and the page version."""
    shared = json.loads(state.read_text())
    times = _review_times(journal)

    def page(at, reasons):
        served = sum(at is not None and at >= start for start in page_starts)
        return next((p for p in range(served, -1, -1) if set(reasons) <= set(PAGES[p])), served)

    notes = {
        take: entry.get("comment")
        for review in shared.get("reviews", {}).values()
        for take, entry in review.get("takes", {}).items()
        if entry.get("comment")
    }
    rows = []
    for pair, votes in shared.get("votes", {}).items():
        speaker = pair.split("|", 1)[1].rsplit("@", 1)[0]
        for vote in votes:
            if vote.get("v") in ("v", "x"):
                rows.append(
                    _row(
                        "pre",
                        vote["case"],
                        speaker,
                        vote,
                        notes,
                        page(vote.get("at"), vote.get("reasons") or []),
                    )
                )
    for pair, review in shared.get("reviews", {}).items():
        speaker = pair.split("|", 1)[1].rsplit("@", 1)[0]
        for take, entry in review.get("takes", {}).items():
            if entry.get("v") in ("v", "x"):
                rows.append(
                    _row(
                        "review",
                        take,
                        speaker,
                        entry,
                        notes,
                        page(times.get(take), entry.get("reasons") or []),
                    )
                )
    return rows


def check_vote_rows(state: Path) -> list[dict]:
    """One row per vote on a failure's takes: `id` "<failure>:<take>", the take, the failure and the vote,
    -1 heard, 0 on the edge, 1 not heard (a threshold page's mark: heard or not)."""
    rows = []
    for failure, marks in (json.loads(state.read_text()).get("detectors") or {}).items():
        if failure not in FAILURES:
            continue
        for take, mark in marks.items():
            vote = mark.get("vote")
            if vote is None and mark.get("heard") is not None:
                vote = -1 if mark["heard"] else 1
            if vote is not None:
                rows.append(dict(id=f"{failure}:{take}", take=take, failure=failure, vote=int(vote)))
    return rows


def _row(stage, take, speaker, vote, notes, page):
    return dict(
        id=f"{stage}:{take}",
        take=take,
        speaker=speaker,
        stage=stage,
        verdict=vote["v"],
        reasons=list(vote.get("reasons") or []),
        note=notes.get(take),
        page=page,
    )


def store_ratings(p, rows: list[dict]) -> tuple[int, int]:
    """Adds the votes the table `ratings` lacks and updates the changed ones; votes withdrawn stay.
    Returns (added, updated)."""
    return _store(
        p, "ratings", "Listeners' votes on takes: verdict, reasons, note and the rating page version.", rows
    )


def store_check_votes(p, rows: list[dict]) -> tuple[int, int]:
    """`store_ratings` for the table `check_votes`."""
    return _store(
        p,
        "check_votes",
        "Listeners' votes on the takes of one failure: -1 heard, 0 on the edge, 1 not.",
        rows,
    )


def _store(p, name, doc, rows):
    table = p.table(name, doc=doc)
    stored = {}
    if p.sql(f"SELECT 1 FROM fg.tables WHERE name = '{name}' AND rows > 0").to_pylist():
        stored = {r["_id"]: r for r in p.sql(f"SELECT * FROM {name}").to_pylist()}
    new = [r for r in rows if r["id"] not in stored]
    if new:
        table.append(new)
    changed = [
        r
        for r in rows
        if r["id"] in stored and any(stored[r["id"]].get(k) != v for k, v in r.items() if k != "id")
    ]
    for r in changed:
        table.update(r["id"], **{k: v for k, v in r.items() if k != "id"})
    return len(new), len(changed)
