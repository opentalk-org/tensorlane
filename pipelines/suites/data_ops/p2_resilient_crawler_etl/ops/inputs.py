from __future__ import annotations

import random

from ops._types import CrawlUrl
from ops.leaves import DOMAINS


def generate_urls(count: int, seed: int = 101) -> list[CrawlUrl]:
    rng = random.Random(seed)
    rows: list[CrawlUrl] = []
    for i in range(count):
        domain = DOMAINS[i % len(DOMAINS)]
        if i < 25:
            behavior, size_hint = ("hung", "normal")
        elif i < 70:
            behavior, size_hint = ("perm_404", "normal")
        elif i < 130:
            behavior, size_hint = (f"transient_{1 + i % 2}", "normal")
        elif i < 180:
            behavior, size_hint = ("legacy_layout", "normal")
        elif i < 195:
            behavior, size_hint = ("healthy", "huge")
        elif i < 200:
            behavior, size_hint = ("healthy", "unfit")
        else:
            behavior, size_hint = ("healthy", "normal")
        slug_id = (i - 200) // 2 if 200 <= i < 360 else i
        utm = f"&utm_source=feed{rng.randint(1, 5)}" if rng.random() < 0.4 else ""
        url = f"HTTPS://{domain.upper()}/articles/topic-{slug_id}?page=1{utm}#top"
        rows.append(CrawlUrl(id=f"u-{i:04d}", url=url, behavior=behavior, size_hint=size_hint))
    rng.shuffle(rows)
    return rows
