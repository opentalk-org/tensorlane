from __future__ import annotations

import asyncio
import hashlib
import re
from collections.abc import Iterator

from ops._types import (
    NormalizedTicket,
    TeamCounterEvent,
    TicketClassification,
    TicketStreamRow,
    TicketTag,
)


def ingest_normalize(subject: str, body: str, customer_tier: str) -> NormalizedTicket:
    """Normalize ticket whitespace, casing metadata, and length."""
    subj_c = re.sub("\\s+", " ", subject).strip()
    body_c = re.sub("\\s+", " ", body).strip()
    return NormalizedTicket(
        subject=subj_c, body=body_c, tier=customer_tier.lower().strip(), char_len=len(subj_c) + len(body_c)
    )


def scrub_pii(normalized: NormalizedTicket) -> str:
    """Scrub emails, phone numbers, and credit card numbers from ticket text."""
    text = f"{normalized.subject} :: {normalized.body}"
    text = re.sub("[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\\.[A-Za-z]{2,}", "[EMAIL]", text)
    text = re.sub("\\b\\d{4}[-\\s]?\\d{4}[-\\s]?\\d{4}[-\\s]?\\d{4}\\b", "[CARD]", text)
    text = re.sub("\\b\\d{3}[-.\\s]?\\d{3}[-.\\s]?\\d{4}\\b", "[PHONE]", text)
    return text


def detect_spam(clean_text: str) -> bool:
    """Flag promotional/bot spam tickets."""
    low = clean_text.lower()
    return any(tok in low for tok in ("free crypto", "airdrop", "win lottery", "buy cheap watches"))


def classify_ticket(clean_text: str, revised: bool) -> TicketClassification:
    low = clean_text.lower()
    if any(k in low for k in ("invoice", "charged", "refund", "billing")):
        return (
            TicketClassification("billing_dispute", "finops", 0.95)
            if revised
            else TicketClassification("billing", "finops", 0.91)
        )
    if any(k in low for k in ("outage", "cluster", "latency", "database")):
        return (
            TicketClassification("infra_incident", "sre", 0.96)
            if revised
            else TicketClassification("infra", "sre", 0.94)
        )
    if any(k in low for k in ("sso", "saml", "login", "token")):
        return (
            TicketClassification("auth_identity", "security", 0.93)
            if revised
            else TicketClassification("auth", "security", 0.89)
        )
    if any(k in low for k in ("gpu", "cuda", "oom", "embedding", "training")):
        return (
            TicketClassification("ml_compute", "sre", 0.92)
            if revised
            else TicketClassification("ml_ops", "ml_platform", 0.88)
        )
    return (
        TicketClassification("general_inquiry", "support", 0.78)
        if revised
        else TicketClassification("general", "support", 0.72)
    )


def route_team(classification: TicketClassification) -> str:
    """Extract owning team for partitioning and SLA routing."""
    return str(classification.team)


def assign_priority(classification: TicketClassification, customer_tier: str, clean_text: str) -> str:
    """Assign ticket priority P0-P3 from category, tier, and urgency signals."""
    low = clean_text.lower()
    urgent = any(k in low for k in ("outage", "completely down", "urgent", "asap"))
    if urgent and (customer_tier == "enterprise" or "infra" in classification.category):
        return "P0"
    if urgent or customer_tier == "enterprise":
        return "P1"
    if customer_tier == "pro":
        return "P2"
    return "P3"


def estimate_sla_mins(priority: str, customer_tier: str) -> int:
    """Compute SLA response target in minutes."""
    base = {"P0": 15, "P1": 45, "P2": 240, "P3": 1440}[priority]
    if customer_tier == "enterprise":
        return max(15, base // 2)
    return base


def extract_tags(
    ticket_id: str, clean_text: str, classification: TicketClassification
) -> Iterator[TicketTag]:
    """Route a ticket to its category, team and up to two keyword tags."""
    low = clean_text.lower()
    tags = [classification.category, classification.team]
    for kw in ("outage", "saml", "oom", "refund", "parquet", "latency"):
        if kw in low:
            tags.append(kw)
    for t in dict.fromkeys(tags[:4]):
        yield TicketTag(ticket_id=ticket_id, raw_tag=t, team=classification.team)


def normalize_tag(raw_tag: str) -> str:
    """Normalize tag to lowercase hyphenated slug."""
    return re.sub("[^a-z0-9]+", "-", raw_tag.lower()).strip("-")


async def kb_lookup(clean_text: str, classification: TicketClassification, priority: str) -> str:
    """Async knowledge-base lookup (concurrency=8, simulated 8-22ms waits)."""
    h = int(hashlib.blake2b(clean_text.encode(), digest_size=4).hexdigest(), 16)
    await asyncio.sleep(0.008 + h % 15 * 0.001)
    cat = classification.category
    return f"KB-{cat.upper()}-{100 + h % 40} ({priority})"


def draft_reply(kb_article: str, priority: str, team: str) -> str:
    """Generate initial support macro reply."""
    return f"[{priority}->{team}] Acknowledged. Applying runbook {kb_article}."


def audit_reclassification(team: str, priority: str, sla_mins: int) -> str:
    """Audit op verifying SLA alignment after classifier overwrite."""
    if priority == "P0" and sla_mins > 30:
        return f"AUDIT_WARN:{team}:{priority}:sla={sla_mins}"
    return f"AUDIT_OK:{team}:{priority}:sla={sla_mins}"


def team_ticket_counter(rows: Iterator[TicketStreamRow]) -> Iterator[TeamCounterEvent]:
    total = high = 0
    for row in rows:
        if row.is_spam:
            continue
        total += 1
        high += row.priority in ("P0", "P1")
        yield TeamCounterEvent(f"cnt-{row.team}-{row.id}", row.id, total, high)
