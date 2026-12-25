from __future__ import annotations

import random

from ops._types import Ticket

TEMPLATES = (
    (
        "billing",
        "Invoice double charge on enterprise account",
        "Hi, my card 4111-2222-3333-4444 was charged twice. Contact alice@corp.io or 555-234-5678 ASAP urgent refund needed.",
    ),
    (
        "infra",
        "Production cluster outage in us-east",
        "Our production database cluster is completely down! Latency spiked to 15s. Call bob.ops@acme.org (555-876-5432) outage urgent.",
    ),
    (
        "auth",
        "SSO login loop with SAML IdP",
        "Users cannot sign in via Okta SAML since the token rotation. Email sec@example.com for logs.",
    ),
    (
        "ml_ops",
        "GPU worker OOM during batch embedding",
        "Training job fails with CUDA OOM on node-4 when batch size > 64. Reach ml@startup.ai.",
    ),
    (
        "general",
        "Feature request: export SQL results to parquet",
        "Would love an option to export dashboards directly. Thanks from dev@team.net.",
    ),
    (
        "spam",
        "FREE CRYPTO AIRDROP CLICK NOW!!!",
        "Buy cheap watches win lottery prize claim now at spammer@bot.biz 555-000-0000!!!",
    ),
)


def make_tickets(start_idx: int, count: int, seed: int, spam_ratio: float = 0.12) -> list[Ticket]:
    rng = random.Random(seed)
    tiers = ("enterprise", "pro", "starter")
    rows: list[Ticket] = []
    for i in range(start_idx, start_idx + count):
        if rng.random() < spam_ratio:
            _, subj, body = TEMPLATES[5]
            tier = "starter"
        else:
            _, subj, body = rng.choice(TEMPLATES[:5])
            tier = rng.choices(tiers, weights=[0.25, 0.45, 0.3])[0]
        rows.append(
            Ticket(id=f"tkt-{i:04d}", subject=f"[{i}] {subj}", body=f"{body} Ref #{i}.", customer_tier=tier)
        )
    return rows
