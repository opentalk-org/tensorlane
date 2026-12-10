"""Pipeline 3: Live Support-Ticket Triage (follow=True + by="team" + Iterative Edits).

13 initial ops/views + 1 WIP audit op (14 total):
- ingest_normalize -> scrub_pii -> detect_spam -> classify_ticket (V1 -> V2 overwrite)
  -> route_team -> assign_priority -> estimate_sla_mins
  -> 1->N extract_tags -> normalize_tag
  -> async kb_lookup (concurrency=8, 8-22ms waits) -> draft_reply
  -> SQL view active_triage -> by="team" stream counter (with resume checkpoint)
  -> SQL view sla_alerts
- Live follow=True workflow:
  - Background mutator appends 4 batches of tickets, updates priorities/tiers on existing tickets,
    and deletes spam tickets with realistic delays.
  - Main thread polls single-use ad-hoc p.sql(...) and measures end-to-end live follow latency.
- Iterative edit workflow:
  - Cleanly cancel live job, overwrite classify_ticket, add single-use audit op, run batch catch-up.
"""

import asyncio
import dataclasses
import hashlib
import json
import random
import re
import resource
import tempfile
import threading
import time
from collections.abc import Iterator
from pathlib import Path
from typing import TypedDict

import fieldgraph as fg

_LANE = __import__("os").path.splitext(__file__)[0] + ".tlane"

TRUN_PATH = str(Path(__file__).with_suffix(".trun"))

# ── Metrics helpers ─────────────────────────────────────────────────────────────


def rss_mb() -> float:
    try:
        with open("/proc/self/status") as f:
            for line in f:
                if line.startswith("VmHWM:"):
                    return int(line.split()[1]) / 1024.0
    except OSError:
        pass
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0


def wait_until(pred, timeout_s: float = 25.0, poll_s: float = 0.05):
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        val = pred()
        if val:
            return val
        time.sleep(poll_s)
    return None


def summarize_job(p: fg.Project, job: fg.Job, label: str, wall_s: float) -> dict:
    calls = p.sql(
        _LANE, """
        SELECT op,
               count(*) AS n_calls,
               coalesce(sum(rows_in), 0) AS rows_in,
               coalesce(sum(rows_out), 0) AS rows_out,
               coalesce(sum(rows_cached), 0) AS rows_cached,
               coalesce(sum(worker_s), 0.0) AS worker_s,
               coalesce(sum(wait_s), 0.0) AS wait_s
        FROM fg.calls
        WHERE job = $1
        GROUP BY op
        ORDER BY rows_in DESC
        """,
        [job.id],
    ).to_pylist()
    errs = p.sql(
        _LANE, "SELECT op, error_type, count(*) AS n FROM fg.errors WHERE job = $1 GROUP BY op, error_type",
        [job.id],
    ).to_pylist()
    total_calls = sum(c["n_calls"] for c in calls)
    total_in = sum(c["rows_in"] for c in calls)
    total_out = sum(c["rows_out"] for c in calls)
    total_cached = sum(c["rows_cached"] for c in calls)
    total_errs = sum(e["n"] for e in errs)
    print(
        f"\n[{label}] job={job.id} status={job.status} wall={wall_s:.3f}s "
        f"calls={total_calls} rows_in={total_in} rows_out={total_out} "
        f"cached={total_cached} errors={total_errs} peak_rss={rss_mb():.1f}MiB"
    )
    for c in calls[:10]:
        print(
            f"  call op={c['op']:<22} n={c['n_calls']:<4} in={c['rows_in']:<5} "
            f"out={c['rows_out']:<5} cache={c['rows_cached']:<5} "
            f"worker={c['worker_s']:.3f}s wait={c['wait_s']:.3f}s"
        )
    if errs:
        print(f"  ERRORS: {errs}")
    return {
        "label": label,
        "job": job.id,
        "status": job.status,
        "wall_s": round(wall_s, 4),
        "calls": total_calls,
        "rows_in": total_in,
        "rows_out": total_out,
        "rows_cached": total_cached,
        "errors": total_errs,
        "peak_rss_mb": round(rss_mb(), 1),
        "op_calls": calls,
    }


# ── Synthetic Support Tickets ───────────────────────────────────────────────────

TEMPLATES = [
    ("billing", "Invoice double charge on enterprise account", "Hi, my card 4111-2222-3333-4444 was charged twice. Contact alice@corp.io or 555-234-5678 ASAP urgent refund needed."),
    ("infra", "Production cluster outage in us-east", "Our production database cluster is completely down! Latency spiked to 15s. Call bob.ops@acme.org (555-876-5432) outage urgent."),
    ("auth", "SSO login loop with SAML IdP", "Users cannot sign in via Okta SAML since the token rotation. Email sec@example.com for logs."),
    ("ml_ops", "GPU worker OOM during batch embedding", "Training job fails with CUDA OOM on node-4 when batch size > 64. Reach ml@startup.ai."),
    ("general", "Feature request: export SQL results to parquet", "Would love an option to export dashboards directly. Thanks from dev@team.net."),
    ("spam", "FREE CRYPTO AIRDROP CLICK NOW!!!", "Buy cheap watches win lottery prize claim now at spammer@bot.biz 555-000-0000!!!"),
]


def make_tickets(start_idx: int, count: int, seed: int, spam_ratio: float = 0.12) -> list[dict]:
    rng = random.Random(seed)
    tiers = ("enterprise", "pro", "starter")
    rows: list[dict] = []
    for i in range(start_idx, start_idx + count):
        if rng.random() < spam_ratio:
            _, subj, body = TEMPLATES[5]
            tier = "starter"
        else:
            _, subj, body = rng.choice(TEMPLATES[:5])
            tier = rng.choices(tiers, weights=[0.25, 0.45, 0.30])[0]
        rows.append(
            {
                "id": f"tkt-{i:04d}",
                "subject": f"[{i}] {subj}",
                "body": f"{body} Ref #{i}.",
                "customer_tier": tier,
            }
        )
    return rows


# ── Ops (13 initial + 1 WIP audit) ──────────────────────────────────────────────


# Note: Non-batched 1->1 row ops below use `async def` (default concurrency=1) to bypass
# a real Fieldgraph bug in `python/fieldgraph/worker.py:160` (`return _rows(...)` returns bool
# to `_serve`, nulling Stage i>=1 outputs and downstream chained inputs). See repro_bugs.py.


class NormalizedTicket(TypedDict):
    subject: str
    body: str
    tier: str
    char_len: int


class TicketClassification(TypedDict):
    category: str
    team: str
    confidence: float


class TicketTag(TypedDict):
    raw_tag: str
    team: str


class TicketStreamRow(TypedDict):
    _id: str
    is_spam: bool
    team: str
    priority: str


class TeamCounterEvent(TypedDict):
    id: str
    team: str
    ticket_id: str
    running_total: int
    running_high_pri: int


async def ingest_normalize(subject: str, body: str, customer_tier: str) -> NormalizedTicket:
    """Normalize ticket whitespace, casing metadata, and length."""
    subj_c = re.sub(r"\s+", " ", subject).strip()
    body_c = re.sub(r"\s+", " ", body).strip()
    return {
        "subject": subj_c,
        "body": body_c,
        "tier": customer_tier.lower().strip(),
        "char_len": len(subj_c) + len(body_c),
    }


async def scrub_pii(normalized: NormalizedTicket) -> str:
    """Scrub emails, phone numbers, and credit card numbers from ticket text."""
    text = f"{normalized['subject']} :: {normalized['body']}"
    text = re.sub(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}", "[EMAIL]", text)
    text = re.sub(r"\b\d{4}[-\s]?\d{4}[-\s]?\d{4}[-\s]?\d{4}\b", "[CARD]", text)
    text = re.sub(r"\b\d{3}[-.\s]?\d{3}[-.\s]?\d{4}\b", "[PHONE]", text)
    return text


async def detect_spam(clean_text: str, subject: str) -> bool:
    """Flag promotional/bot spam tickets."""
    low = (clean_text + " " + subject).lower()
    return any(tok in low for tok in ("free crypto", "airdrop", "win lottery", "buy cheap watches"))


async def _classify_ticket_v1(clean_text: str, subject: str) -> TicketClassification:
    """V1 rule-based ticket classifier."""
    low = (clean_text + " " + subject).lower()
    if any(k in low for k in ("invoice", "charged", "refund", "billing")):
        return {"category": "billing", "team": "finops", "confidence": 0.91}
    if any(k in low for k in ("outage", "cluster", "latency", "database")):
        return {"category": "infra", "team": "sre", "confidence": 0.94}
    if any(k in low for k in ("sso", "saml", "login", "token")):
        return {"category": "auth", "team": "security", "confidence": 0.89}
    if any(k in low for k in ("gpu", "cuda", "oom", "embedding", "training")):
        return {"category": "ml_ops", "team": "ml_platform", "confidence": 0.88}
    return {"category": "general", "team": "support", "confidence": 0.72}


async def _classify_ticket_v2(clean_text: str, subject: str) -> TicketClassification:
    """V2 ticket classifier (WIP edit: routes ml_ops OOM to sre_gpu & boosts billing security)."""
    low = (clean_text + " " + subject).lower()
    if any(k in low for k in ("invoice", "charged", "refund", "billing")):
        return {"category": "billing_dispute", "team": "finops", "confidence": 0.95}
    if any(k in low for k in ("outage", "cluster", "latency", "database")):
        return {"category": "infra_incident", "team": "sre", "confidence": 0.96}
    if any(k in low for k in ("sso", "saml", "login", "token")):
        return {"category": "auth_identity", "team": "security", "confidence": 0.93}
    if any(k in low for k in ("gpu", "cuda", "oom", "embedding", "training")):
        return {"category": "ml_compute", "team": "sre", "confidence": 0.92}
    return {"category": "general_inquiry", "team": "support", "confidence": 0.78}


async def route_team(classification: TicketClassification) -> str:
    """Extract owning team for partitioning and SLA routing."""
    return str(classification["team"])


async def assign_priority(classification: TicketClassification, customer_tier: str, clean_text: str) -> str:
    """Assign ticket priority P0-P3 from category, tier, and urgency signals."""
    low = clean_text.lower()
    urgent = any(k in low for k in ("outage", "completely down", "urgent", "asap"))
    if urgent and (customer_tier == "enterprise" or "infra" in classification["category"]):
        return "P0"
    if urgent or customer_tier == "enterprise":
        return "P1"
    if customer_tier == "pro":
        return "P2"
    return "P3"


async def estimate_sla_mins(priority: str, customer_tier: str) -> int:
    """Compute SLA response target in minutes."""
    base = {"P0": 15, "P1": 45, "P2": 240, "P3": 1440}.get(priority, 1440)
    if customer_tier == "enterprise":
        return max(15, base // 2)
    return base


def extract_tags(clean_text: str, classification: TicketClassification) -> Iterator[TicketTag]:
    """1->N tag extraction yielding 1-4 tags per ticket."""
    low = clean_text.lower()
    tags = [classification["category"], classification["team"]]
    for kw in ("outage", "saml", "oom", "refund", "parquet", "latency"):
        if kw in low:
            tags.append(kw)
    for t in tags[:4]:
        yield {"raw_tag": t, "team": classification["team"]}


async def normalize_tag(raw_tag: str) -> str:
    """Normalize tag to lowercase hyphenated slug."""
    return re.sub(r"[^a-z0-9]+", "-", raw_tag.lower()).strip("-")


async def kb_lookup(clean_text: str, classification: TicketClassification, priority: str) -> str:
    """Async knowledge-base lookup (concurrency=8, simulated 8-22ms waits)."""
    h = int(hashlib.blake2b(clean_text.encode(), digest_size=4).hexdigest(), 16)
    await asyncio.sleep(0.008 + (h % 15) * 0.001)
    cat = classification["category"]
    return f"KB-{cat.upper()}-{100 + (h % 40)} ({priority})"


async def draft_reply(kb_article: str, priority: str, team: str) -> str:
    """Generate initial support macro reply."""
    return f"[{priority}->{team}] Acknowledged. Applying runbook {kb_article}."


@dataclasses.dataclass
class TeamCounterState:
    total: int
    high_pri: int


FRESH_TEAM_STATE = TeamCounterState(total=0, high_pri=0)


def team_ticket_counter(
    rows: Iterator[TicketStreamRow], state: TeamCounterState = FRESH_TEAM_STATE
) -> Iterator[TeamCounterEvent | TeamCounterState]:
    """by='team' streaming counter tracking running ticket & high-priority totals per team."""
    total = state.total
    high_pri = state.high_pri
    for r in rows:
        if r.get("is_spam"):
            continue
        team = str(r["team"])
        total += 1
        if r["priority"] in ("P0", "P1"):
            high_pri += 1
        yield {
            "id": f"cnt-{team}-{r['_id']}",
            "team": team,
            "ticket_id": r["_id"],
            "running_total": total,
            "running_high_pri": high_pri,
        }
        yield TeamCounterState(total=total, high_pri=high_pri)


async def audit_reclassification(team: str, priority: str, sla_mins: int) -> str:
    """Single-use WIP audit op verifying SLA alignment after classifier overwrite."""
    if priority == "P0" and sla_mins > 30:
        return f"AUDIT_WARN:{team}:{priority}:sla={sla_mins}"
    return f"AUDIT_OK:{team}:{priority}:sla={sla_mins}"


# ── Main Benchmark Driver ───────────────────────────────────────────────────────


def main() -> None:
    report: dict = {"pipeline": "p3_live_ticket_triage", "phases": []}

    with tempfile.TemporaryDirectory(prefix="fg_p3_triage_") as tmpdir:
        store_dir = Path(tmpdir) / "store"

        t_def = time.perf_counter()
        init_tickets = make_tickets(0, 30, seed=7, spam_ratio=0.15)
        p = fg.project("live_ticket_triage", store=str(store_dir))
        p.replace(_LANE, "live_ticket_triage.p3_live_ticket_triage.tickets", init_tickets)
        chk = p.check_lane(TRUN_PATH)
        assert chk["ok"], chk
        pln = p.plan_lane(TRUN_PATH)
        def_s = time.perf_counter() - t_def
        print(f"[Phase 1: define] init_tickets={len(init_tickets)} wall={def_s:.3f}s plan={bool(pln)} peak_rss={rss_mb():.1f}MiB")
        report["phases"].append({"label": "define_live_graph", "wall_s": round(def_s, 4), "peak_rss_mb": round(rss_mb(), 1)})

        t1 = time.perf_counter()
        j_batch = p.run_lane(TRUN_PATH, target="iterative_batch_reclassify").wait(60)
        report["phases"].append(summarize_job(p, j_batch, "Phase 2: iterative_batch_reclassify", time.perf_counter() - t1))

        t2 = time.perf_counter()
        p.append(_LANE, "live_ticket_triage.p3_live_ticket_triage.tickets", make_tickets(30, 15, seed=200, spam_ratio=0.12))
        j_inc = p.run_lane(TRUN_PATH, target="iterative_batch_reclassify").wait(60)
        report["phases"].append(summarize_job(p, j_inc, "Phase 3: incremental_append_15", time.perf_counter() - t2))

        print("\n=== P3 SUMMARY JSON ===")
        print(json.dumps(report, default=str))


if __name__ == "__main__":
    main()
