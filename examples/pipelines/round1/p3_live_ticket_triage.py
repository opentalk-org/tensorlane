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

import fieldgraph as fg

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
        """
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
        "SELECT op, error_type, count(*) AS n FROM fg.errors WHERE job = $1 GROUP BY op, error_type",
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


async def ingest_normalize(subject: str, body: str, customer_tier: str) -> dict:
    """Normalize ticket whitespace, casing metadata, and length."""
    subj_c = re.sub(r"\s+", " ", subject).strip()
    body_c = re.sub(r"\s+", " ", body).strip()
    return {
        "subject": subj_c,
        "body": body_c,
        "tier": customer_tier.lower().strip(),
        "char_len": len(subj_c) + len(body_c),
    }


async def scrub_pii(normalized: dict) -> str:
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


async def _classify_ticket_v1(clean_text: str, subject: str) -> dict:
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


async def _classify_ticket_v2(clean_text: str, subject: str) -> dict:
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


async def route_team(cls: dict) -> str:
    """Extract owning team for partitioning and SLA routing."""
    return str(cls["team"])


async def assign_priority(cls: dict, customer_tier: str, clean_text: str) -> str:
    """Assign ticket priority P0-P3 from category, tier, and urgency signals."""
    low = clean_text.lower()
    urgent = any(k in low for k in ("outage", "completely down", "urgent", "asap"))
    if urgent and (customer_tier == "enterprise" or "infra" in cls["category"]):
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


def extract_tags(clean_text: str, cls: dict) -> Iterator[dict]:
    """1->N tag extraction yielding 1-4 tags per ticket."""
    low = clean_text.lower()
    tags = [cls["category"], cls["team"]]
    for kw in ("outage", "saml", "oom", "refund", "parquet", "latency"):
        if kw in low:
            tags.append(kw)
    for t in tags[:4]:
        yield {"raw_tag": t, "team": cls["team"]}


async def normalize_tag(raw_tag: str) -> str:
    """Normalize tag to lowercase hyphenated slug."""
    return re.sub(r"[^a-z0-9]+", "-", raw_tag.lower()).strip("-")


async def kb_lookup(clean_text: str, cls: dict, priority: str) -> str:
    """Async knowledge-base lookup (concurrency=8, simulated 8-22ms waits)."""
    h = int(hashlib.blake2b(clean_text.encode(), digest_size=4).hexdigest(), 16)
    await asyncio.sleep(0.008 + (h % 15) * 0.001)
    cat = cls["category"]
    return f"KB-{cat.upper()}-{100 + (h % 40)} ({priority})"


async def draft_reply(kb_article: str, priority: str, team: str) -> str:
    """Generate initial support macro reply."""
    return f"[{priority}->{team}] Acknowledged. Applying runbook {kb_article}."


@dataclasses.dataclass
class TeamCounterState:
    counts: dict


FRESH_TEAM_STATE = TeamCounterState({})


def team_ticket_counter(
    rows: Iterator[dict], state: TeamCounterState = FRESH_TEAM_STATE
) -> Iterator[dict | TeamCounterState]:
    """by='team' streaming counter tracking running ticket & high-priority totals per team."""
    acc = {k: dict(v) for k, v in state.counts.items()}
    for r in rows:
        if r.get("is_spam"):
            continue
        team = str(r["team"])
        cur = acc.setdefault(team, {"total": 0, "high_pri": 0})
        cur["total"] += 1
        if r["priority"] in ("P0", "P1"):
            cur["high_pri"] += 1
        yield {
            "id": f"cnt-{team}-{r['_id']}",
            "team": team,
            "ticket_id": r["_id"],
            "running_total": cur["total"],
            "running_high_pri": cur["high_pri"],
        }
        yield TeamCounterState({k: dict(v) for k, v in acc.items()})


async def audit_reclassification(team: str, priority: str, sla_mins: int, draft: str) -> str:
    """Single-use WIP audit op verifying SLA alignment after classifier overwrite."""
    if priority == "P0" and sla_mins > 30:
        return f"AUDIT_WARN:{team}:{priority}:sla={sla_mins}"
    return f"AUDIT_OK:{team}:{priority}:sla={sla_mins}"


# ── Main Benchmark Driver ───────────────────────────────────────────────────────


def main() -> None:
    report: dict = {"pipeline": "p3_live_ticket_triage", "phases": []}

    with tempfile.TemporaryDirectory(prefix="fg_p3_triage_") as tmpdir:
        store_dir = Path(tmpdir) / "store"

        # ── Phase 0: Isolated Probe for by="team" on SQL view under follow=True ─
        p_probe = fg.project("probe_by_view", store=str(Path(tmpdir) / "store_probe"))
        pt = p_probe.table("tickets", make_tickets(0, 10, seed=7, spam_ratio=0.15))
        pt["norm"] = fg.op(ingest_normalize)(pt.subject, pt.body, pt.customer_tier)
        pt["clean_text"] = fg.op(scrub_pii)(pt.norm)
        pt["is_spam"] = fg.op(detect_spam)(pt.clean_text, pt.subject)
        pt["cls"] = fg.op(_classify_ticket_v1, name="classify_ticket")(pt.clean_text, pt.subject)
        pt["team"] = fg.op(route_team)(pt.cls)
        pt["priority"] = fg.op(assign_priority)(pt.cls, pt.customer_tier, pt.clean_text)
        pt["sla_mins"] = fg.op(estimate_sla_mins)(pt.priority, pt.customer_tier)
        pt["kb_article"] = fg.op(kb_lookup, concurrency=8)(pt.clean_text, pt.cls, pt.priority)
        pt["draft"] = fg.op(draft_reply)(pt.kb_article, pt.priority, pt.team)
        pv = p_probe.view(
            "active_triage",
            "SELECT _id, team, priority, sla_mins, kb_article, draft FROM tickets WHERE NOT is_spam",
        )
        p_tc = p_probe.table(
            "team_counts_from_view",
            fg.op(team_ticket_counter, by="team", resume="state")(pv),
        )
        j_probe = p_probe.run(pt, pv, p_tc, follow=True, name="probe_by_on_view")
        j_probe.wait(timeout=8)
        if j_probe.status == "failed":
            perr = p_probe.sql(
                "SELECT op, error_type, message FROM fg.errors WHERE job = $1 LIMIT 3", [j_probe.id]
            ).to_pylist()
            print(f"[Phase 0: REAL FG BUG HIT] by='team' over SQL view under follow=True failed: {perr}")
            report["bugs_hit"] = report.get("bugs_hit", []) + [{"phase": "probe_by_on_view", "errors": perr}]
        else:
            j_probe.cancel()
            j_probe.wait(timeout=10)

        # ── Phase 1: Define Initial 30 Tickets & 13-Node Live Graph ─────────────
        t_def = time.perf_counter()
        init_tickets = make_tickets(0, 30, seed=7, spam_ratio=0.15)
        spam_ids = [r["id"] for r in init_tickets if "FREE CRYPTO" in r["subject"]]
        non_spam_ids = [r["id"] for r in init_tickets if "FREE CRYPTO" not in r["subject"]]

        p = fg.project("live_ticket_triage", store=str(store_dir))
        tickets = p.table("tickets", init_tickets, doc="Live support ticket stream.")

        tickets["norm"] = fg.op(ingest_normalize)(tickets.subject, tickets.body, tickets.customer_tier)
        tickets["clean_text"] = fg.op(scrub_pii)(tickets.norm)
        tickets["is_spam"] = fg.op(detect_spam)(tickets.clean_text, tickets.subject)
        tickets["cls"] = fg.op(_classify_ticket_v1, name="classify_ticket")(tickets.clean_text, tickets.subject)
        tickets["team"] = fg.op(route_team)(tickets.cls)
        tickets["priority"] = fg.op(assign_priority)(tickets.cls, tickets.customer_tier, tickets.clean_text)
        tickets["sla_mins"] = fg.op(estimate_sla_mins)(tickets.priority, tickets.customer_tier)
        tickets["kb_article"] = fg.op(kb_lookup, concurrency=8)(tickets.clean_text, tickets.cls, tickets.priority)
        tickets["draft"] = fg.op(draft_reply)(tickets.kb_article, tickets.priority, tickets.team)

        tags = p.table(
            "tags",
            fg.op(extract_tags, key=None)(tickets.clean_text, tickets.cls),
            doc="1->N extracted ticket tags.",
        )
        tags["slug"] = fg.op(normalize_tag)(tags.raw_tag)

        active_triage = p.view(
            "active_triage",
            """
            SELECT _id, team, priority, sla_mins, kb_article, draft
            FROM tickets
            WHERE NOT is_spam
            """,
            doc="Non-spam enriched tickets for live routing.",
        )
        team_counts = p.table(
            "team_counts",
            fg.op(team_ticket_counter, by="team", resume="state")(tickets),
            doc="by='team' streaming running ticket counts.",
        )
        sla_alerts = p.view(
            "sla_alerts",
            """
            SELECT _id, team, priority, sla_mins, kb_article
            FROM active_triage
            WHERE priority IN ('P0', 'P1') AND sla_mins <= 60
            """,
            doc="High-priority SLA alert stream.",
        )
        def_s = time.perf_counter() - t_def
        print(
            f"[Phase 1: define] init_tickets={len(init_tickets)} spam={len(spam_ids)} "
            f"wall={def_s:.3f}s peak_rss={rss_mb():.1f}MiB"
        )
        report["phases"].append({"label": "define_live_graph", "wall_s": round(def_s, 4), "peak_rss_mb": round(rss_mb(), 1)})

        # ── Phase 2: Start Live follow=True Job & Wait for Initial Catch-up ─────
        t_live_start = time.perf_counter()
        j_live = p.run(
            tickets, tags, active_triage, team_counts, sla_alerts, follow=True, name="live_triage_follow"
        )
        expected_init_active = len(non_spam_ids)
        ok_init = wait_until(
            lambda: p.sql("SELECT count(*) AS n FROM team_counts").to_pylist()[0]["n"] >= expected_init_active,
            timeout_s=30.0,
        )
        init_catchup_s = time.perf_counter() - t_live_start
        assert ok_init, f"Initial follow catchup timed out! status={j_live.status}"
        print(
            f"[Phase 2: live_initial_catchup] job={j_live.id} status={j_live.status} "
            f"active={expected_init_active} wall={init_catchup_s:.3f}s peak_rss={rss_mb():.1f}MiB"
        )
        report["phases"].append(
            {
                "label": "live_initial_catchup",
                "job": j_live.id,
                "active_rows": expected_init_active,
                "wall_s": round(init_catchup_s, 4),
                "peak_rss_mb": round(rss_mb(), 1),
            }
        )

        # ── Phase 3: Concurrent Live Mutations (Appends, Updates, Deletes) ──────
        mutation_log: list[dict] = []
        mutator_error: list[BaseException] = []
        done_event = threading.Event()
        events_q: list[tuple[str, float, dict]] = []
        q_lock = threading.Lock()

        def background_mutator() -> None:
            try:
                next_idx = 30
                # 3 batches of 15 tickets each (+45 tickets -> 75 total)
                for b in range(3):
                    time.sleep(0.5)
                    batch = make_tickets(next_idx, 15, seed=200 + b, spam_ratio=0.12)
                    next_idx += 15
                    t_m = time.perf_counter()
                    tickets.append(batch)
                    non_spam_batch = [r["id"] for r in batch if "FREE CRYPTO" not in r["subject"]]
                    with q_lock:
                        events_q.append(("append", t_m, {"batch": b, "count": len(batch), "last_id": non_spam_batch[-1]}))

                # Update priorities via tier & urgency escalation on 4 non-spam tickets
                time.sleep(0.5)
                upd_ids = non_spam_ids[:4]
                t_u = time.perf_counter()
                for uid in upd_ids:
                    tickets.update(
                        uid,
                        customer_tier="enterprise",
                        subject=f"[ESCALATED] Production outage urgent for {uid}",
                    )
                with q_lock:
                    events_q.append(("update", t_u, {"ids": upd_ids}))

                # Delete up to 4 spam tickets
                time.sleep(0.5)
                del_ids = spam_ids[:4]
                t_d = time.perf_counter()
                for did in del_ids:
                    tickets.delete(did)
                with q_lock:
                    events_q.append(("delete", t_d, {"ids": del_ids}))
            except BaseException as exc:
                mutator_error.append(exc)
            finally:
                done_event.set()

        t_mut_start = time.perf_counter()
        th = threading.Thread(target=background_mutator, daemon=True)
        th.start()

        seen_events = 0
        while not done_event.is_set() or seen_events < len(events_q):
            ev = None
            with q_lock:
                if seen_events < len(events_q):
                    ev = events_q[seen_events]
                    seen_events += 1
            if ev is None:
                time.sleep(0.05)
                continue

            kind, t_emit, meta = ev
            if kind == "append":
                target_id = meta["last_id"]
                ok = wait_until(
                    lambda: p.sql(
                        "SELECT count(*) AS n FROM active_triage WHERE _id = $1", [target_id]
                    ).to_pylist()[0]["n"]
                    == 1,
                    timeout_s=25.0,
                )
                lat = time.perf_counter() - t_emit
                mutation_log.append({"kind": kind, "batch": meta["batch"], "ok": bool(ok), "latency_s": round(lat, 4)})
                print(f"  [live append batch={meta['batch']}] +{meta['count']} rows -> visible in active_triage in {lat:.3f}s (ok={bool(ok)})")
            elif kind == "update":
                uid_last = meta["ids"][-1]
                ok = wait_until(
                    lambda: p.sql(
                        "SELECT priority FROM sla_alerts WHERE _id = $1", [uid_last]
                    ).to_pylist()
                    == [{"priority": "P0"}],
                    timeout_s=25.0,
                )
                lat = time.perf_counter() - t_emit
                mutation_log.append({"kind": kind, "count": len(meta["ids"]), "ok": bool(ok), "latency_s": round(lat, 4)})
                print(f"  [live update] {len(meta['ids'])} escalated -> P0 in sla_alerts in {lat:.3f}s (ok={bool(ok)})")
            elif kind == "delete":
                del_last = meta["ids"][-1] if meta["ids"] else None
                if del_last:
                    ok = wait_until(
                        lambda: p.sql("SELECT count(*) AS n FROM tickets WHERE _id = $1", [del_last]).to_pylist()[0]["n"] == 0,
                        timeout_s=15.0,
                    )
                else:
                    ok = True
                lat = time.perf_counter() - t_emit
                mutation_log.append({"kind": kind, "count": len(meta["ids"]), "ok": bool(ok), "latency_s": round(lat, 4)})
                print(f"  [live delete] {len(meta['ids'])} spam removed in {lat:.3f}s (ok={bool(ok)})")

        th.join(timeout=10)
        if mutator_error:
            raise mutator_error[0]

        # Ad-hoc SQL polling snapshot while live job is still running
        t_poll = time.perf_counter()
        live_teams = p.sql(
            "SELECT team, max(running_total) AS total, max(running_high_pri) AS high_pri FROM team_counts GROUP BY team ORDER BY total DESC"
        ).to_pylist()
        live_alerts = p.sql("SELECT count(*) AS n FROM sla_alerts").to_pylist()[0]["n"]
        live_tags = p.sql("SELECT count(*) AS n FROM tags").to_pylist()[0]["n"]
        poll_s = time.perf_counter() - t_poll
        mut_total_s = time.perf_counter() - t_mut_start
        print(
            f"[Phase 3: live_mutations_complete] total_wall={mut_total_s:.3f}s sql_poll={poll_s:.4f}s "
            f"sla_alerts={live_alerts} tags={live_tags} team_counts={live_teams}"
        )
        report["phases"].append(
            {
                "label": "live_mutations_and_polling",
                "wall_s": round(mut_total_s, 4),
                "sql_poll_s": round(poll_s, 4),
                "mutations": mutation_log,
                "sla_alerts": live_alerts,
                "tags": live_tags,
                "team_counts": live_teams,
            }
        )

        # ── Phase 4: Clean Cancel of Live Job ───────────────────────────────────
        t_can = time.perf_counter()
        j_live.cancel()
        j_live.wait(timeout=30)
        can_s = time.perf_counter() - t_can
        report["phases"].append(summarize_job(p, j_live, "Phase 4: live_job_cancelled", can_s))
        print(f"  live job final status after cancel: {j_live.status} (cancel+wait={can_s:.3f}s)")

        # ── Phase 5: Overwrite Classifier + Add Single-Use Audit Op + Batch Pass ──
        t_edit = time.perf_counter()
        tickets["cls"] = fg.op(_classify_ticket_v2, name="classify_ticket")(tickets.clean_text, tickets.subject)
        tickets["team"] = fg.op(route_team)(tickets.cls)
        tickets["priority"] = fg.op(assign_priority)(tickets.cls, tickets.customer_tier, tickets.clean_text)
        tickets["sla_mins"] = fg.op(estimate_sla_mins)(tickets.priority, tickets.customer_tier)
        tickets["kb_article"] = fg.op(kb_lookup, concurrency=8)(tickets.clean_text, tickets.cls, tickets.priority)
        tickets["draft"] = fg.op(draft_reply)(tickets.kb_article, tickets.priority, tickets.team)
        tickets["audit"] = fg.op(audit_reclassification)(tickets.team, tickets.priority, tickets.sla_mins, tickets.draft)

        tags = p.table(
            "tags",
            fg.op(extract_tags, key=None)(tickets.clean_text, tickets.cls),
            doc="1->N extracted ticket tags.",
        )
        tags["slug"] = fg.op(normalize_tag)(tags.raw_tag)
        team_counts = p.table(
            "team_counts",
            fg.op(team_ticket_counter, by="team", resume="state")(tickets),
            doc="by='team' streaming running ticket counts.",
        )

        j_batch = p.run(
            tickets, tags, active_triage, team_counts, sla_alerts, follow=False, name="iterative_batch_reclassify"
        ).wait()
        edit_s = time.perf_counter() - t_edit
        report["phases"].append(summarize_job(p, j_batch, "Phase 5: iterative_overwrite_and_audit", edit_s))
        assert j_batch.status == "succeeded", f"Iterative batch pass failed: {j_batch.status}"

        post_teams = p.sql(
            "SELECT team, max(running_total) AS total, max(running_high_pri) AS high_pri FROM team_counts GROUP BY team ORDER BY total DESC"
        ).to_pylist()
        audit_summary = p.sql(
            "SELECT substr(audit, 1, 9) AS status, count(*) AS cnt FROM tickets GROUP BY 1"
        ).to_pylist()
        print(f"  post-overwrite team_counts={post_teams}")
        print(f"  audit_summary={audit_summary}")

        print("\n=== P3 SUMMARY JSON ===")
        print(json.dumps(report, default=str))


if __name__ == "__main__":
    main()
