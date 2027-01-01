from __future__ import annotations

import asyncio
import hashlib
import re
from collections.abc import Iterator
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

from ops._types import (
    BadUrlDiagnosis,
    CrawlError,
    Entities,
    ExtractedLink,
    FetchedPage,
    ParsedHtml,
    ScoredPage,
)

DOMAINS = (
    "docs.example.org",
    "blog.acme.io",
    "news.techwire.net",
    "wiki.openml.dev",
    "shop.gadgets.co",
    "forum.rustaceans.org",
    "research.ai-lab.edu",
    "status.cloudops.io",
)
KNOWN_ENTITIES = ("Fieldgraph", "DataFusion", "LanceDB", "PyArrow", "Rust", "Kubernetes", "Ray", "Spark")


def normalize_url(url: str) -> str:
    """Canonicalize scheme, hostname, tracking params, and fragment."""
    parts = urlsplit(url.strip())
    scheme = parts.scheme.lower() or "https"
    netloc = parts.netloc.lower()
    qs = [(k, v) for k, v in parse_qsl(parts.query) if not k.startswith("utm_")]
    qs.sort()
    return urlunsplit((scheme, netloc, parts.path.rstrip("/") or "/", urlencode(qs), ""))


def extract_domain(norm_url: str) -> str:
    """Extract normalized domain host."""
    return urlsplit(norm_url).netloc


def check_robots(domain: str, norm_url: str) -> bool:
    """Evaluate simulated robots.txt crawl policy."""
    return "/private/" not in norm_url and (not domain.startswith("blocked."))


async def fetch_page(
    id: str, norm_url: str, behavior: str, size_hint: str, allowed: bool, max_attempts: int
) -> FetchedPage | CrawlError:
    """Replay the finite HTTP fixture with a per-request retry budget."""
    if not allowed:
        return CrawlError(id, norm_url, "check_robots", "Forbidden", "blocked by robots")
    if behavior == "hung":
        return CrawlError(id, norm_url, "fetch_page", "TimeoutError", "timeout")
    if behavior == "perm_404":
        return CrawlError(id, norm_url, "fetch_page", "HTTPError", "404")
    failures = int(behavior.split("_")[1]) if behavior.startswith("transient_") else 0
    if failures >= max_attempts:
        return CrawlError(id, norm_url, "fetch_page", "ConnectionError", "503")
    if size_hint == "unfit":
        return CrawlError(
            id, norm_url, "extract_entities_batched", "MemoryError", "single item exceeds budget"
        )

    topic = urlsplit(norm_url).path.split("/")[-1]
    # Replicas of a topic on other hosts share article content.
    h = int(hashlib.blake2b(topic.encode(), digest_size=4).hexdigest(), 16)
    rtt_s = 0.002 + (h % 13) * 0.001
    for _ in range(failures + 1):
        await asyncio.sleep(rtt_s)
    entities = KNOWN_ENTITIES
    domain = extract_domain(norm_url)
    picked = [entities[(h + j) % len(entities)] for j in range(3)]
    links_html = "".join(
        f'<a href="https://{DOMAINS[(h + k) % len(DOMAINS)]}/ref/{topic}-{k}">ref {k}</a> '
        for k in range(2 + (h % 4))
    )
    body_text = (
        f"Analysis of {topic} covering {picked[0]}, {picked[1]}, and {picked[2]}. "
        f"Streaming architecture benchmarks and distributed storage latency study. "
        f"Canonical digest seed {topic}."
    )

    if behavior == "legacy_layout":
        html = f"<html><body><div class='legacy-post'><h1>{topic}</h1><p>{body_text}</p>{links_html}</div></body></html>"
        layout = "legacy"
    else:
        html = f"<html><body><article><h1>{topic}</h1><p>{body_text}</p>{links_html}</article></body></html>"
        layout = "modern"

    return FetchedPage(
        id, norm_url, size_hint, failures + 1, 200, html, layout, domain, round(rtt_s * 1000, 2)
    )


def parse_html(fetched: FetchedPage) -> ParsedHtml:
    html = fetched.html
    if "<article>" not in html and "legacy-post" not in html:
        raise ValueError("unrecognized HTML container")
    title = re.search(r"<h1>([^<]+)</h1>", html)
    body = re.search(r"<p>([^<]+)</p>", html)
    if not (title and body):
        raise ValueError("missing title or article body")
    return ParsedHtml(
        fetched.id,
        fetched.norm_url,
        fetched.domain,
        fetched.size_hint,
        title.group(1),
        body.group(1),
        re.findall(r'href="([^"]+)"', html),
        fetched.layout,
    )


def extract_entities_batched(bodies: list[str], hints: list[str]) -> list[Entities]:
    if "unfit" in hints or ("huge" in hints and len(hints) > 4):
        raise MemoryError("entity extraction memory budget exceeded")
    return [Entities([ent for ent in KNOWN_ENTITIES if ent in body]) for body in bodies]


def compute_content_hash(body: str) -> str:
    return hashlib.sha256(body.encode()).hexdigest()[:24]


def extract_links(page_id: str, hrefs: list[str], domain: str) -> Iterator[ExtractedLink]:
    for idx, href in enumerate(hrefs):
        yield ExtractedLink(page_id, idx, domain, href)


def classify_link(target_url: str, source_domain: str) -> str:
    """Classify extracted link as internal vs external_ref."""
    target_dom = urlsplit(target_url).netloc
    if target_dom == source_domain:
        return "internal"
    return "external_ref"


def score_page(parsed: ParsedHtml, entities: list[str], content_hash: str) -> ScoredPage:
    """Score crawled page value based on body length, entity density, and link count."""
    words = len(parsed.body.split())
    ent_bonus = len(entities) * 0.18
    link_bonus = min(len(parsed.hrefs), 5) * 0.05
    return ScoredPage(
        parsed.id,
        parsed.norm_url,
        parsed.domain,
        content_hash,
        round(min(1.0, words / 40.0 * 0.35 + ent_bonus + link_bonus), 4),
    )


def diagnose_bad_url(
    id: str, url: str, op_name: str, error_type: str, message: str
) -> Iterator[BadUrlDiagnosis]:
    """Classify crawl failures for remediation."""
    if "Timeout" in error_type or "timeout" in message.lower():
        action = "ACTION:blocklist_slow_origin"
    elif "404" in message:
        action = "ACTION:prune_dead_url"
    elif "MemoryError" in error_type:
        action = "ACTION:route_to_highmem_worker"
    elif "legacy DOM" in message or "ParserError" in message:
        action = "ACTION:fix_html_parser"
    else:
        action = f"ACTION:investigate_{op_name}"
    yield BadUrlDiagnosis(id=id, url=url, op_name=op_name, action=action)
