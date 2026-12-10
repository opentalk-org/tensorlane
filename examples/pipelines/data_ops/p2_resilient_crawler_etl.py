"""Pipeline 2: Resilient Web-Crawler / Scraper ETL (Crashes, Timeouts & Batch-Split Recovery).

1,000 URLs, 13 initial ops/views + 1 WIP diagnostic op (14 total):
- Flaky async HTTP fetches (concurrency=16, timeout=0.35s, retries=3):
  - ~800 healthy URLs
  - ~60 transient 503 URLs (fail 1-2 attempts, recover via retries=3)
  - ~25 hung URLs (sleep 1.2s -> real timeout at 0.35s -> fg.errors)
  - ~45 permanent 404 URLs (-> fg.errors)
  - ~50 legacy-DOM URLs (deliberate bug in parse_html v1 -> fg.errors, fixed in WIP overwrite!)
  - ~15 splittable-OOM URLs (MemoryError when batch > 4 -> recovered by batch-split!)
  - ~5 always-OOM URLs (MemoryError even at batch=1 -> fg.errors, siblings survive!)
- Downstream 1->N link extraction, content-hash dedup SQL view, domain rollup, external links view
- WIP workflow: cold run with crashes -> SQL inspect fg.errors & fg.calls -> single-use diagnostic op
  -> overwrite parse_html to fix legacy bug -> rerun recovery -> explicit refresh= benchmark.
"""

import asyncio
import hashlib
import json
import os
import random
import re
import resource
import tempfile
import time
from collections.abc import Iterator
from pathlib import Path
from typing import TypedDict
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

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


def summarize_job(p: fg.Project, job: fg.Job, label: str, wall_s: float) -> dict:
    calls = p.sql(
        _LANE, """
        SELECT op,
               count(*) AS n_calls,
               coalesce(sum(rows_in), 0) AS rows_in,
               coalesce(sum(rows_out), 0) AS rows_out,
               coalesce(sum(rows_cached), 0) AS rows_cached,
               coalesce(sum(worker_s), 0.0) AS worker_s,
               coalesce(sum(wait_s), 0.0) AS wait_s,
               coalesce(sum(bytes_in), 0) AS bytes_in,
               coalesce(sum(bytes_out), 0) AS bytes_out
        FROM fg.calls
        WHERE job = $1
        GROUP BY op
        ORDER BY worker_s DESC
        """,
        [job.id],
    ).to_pylist()
    errs = p.sql(
        _LANE, """
        SELECT op, error_type, count(*) AS n, min(attempts) AS min_att, max(attempts) AS max_att
        FROM fg.errors
        WHERE job = $1
        GROUP BY op, error_type
        ORDER BY n DESC
        """,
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
            f"  call op={c['op']:<25} n={c['n_calls']:<4} in={c['rows_in']:<6} "
            f"out={c['rows_out']:<6} cache={c['rows_cached']:<6} "
            f"worker={c['worker_s']:.3f}s wait={c['wait_s']:.3f}s"
        )
    if errs:
        print(f"  ERRORS ({total_errs} total):")
        for e in errs:
            print(f"    op={e['op']:<25} type={e['error_type']:<18} n={e['n']:<4} attempts={e['min_att']}..{e['max_att']}")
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
        "error_breakdown": errs,
        "peak_rss_mb": round(rss_mb(), 1),
        "op_calls": calls,
    }


# ── Synthetic URL Dataset Generator (1,000 URLs) ────────────────────────────────

DOMAINS = [
    "docs.example.org",
    "blog.acme.io",
    "news.techwire.net",
    "wiki.openml.dev",
    "shop.gadgets.co",
    "forum.rustaceans.org",
    "research.ai-lab.edu",
    "status.cloudops.io",
]


def generate_urls(count: int, attempt_dir: str, seed: int = 101) -> list[dict]:
    rng = random.Random(seed)
    rows: list[dict] = []
    # Deterministic mix totaling `count` (1,000):
    # 0..24    (25): hung (timeout)
    # 25..69   (45): perm_404
    # 70..129  (60): transient (succeeds on attempt 2 or 3)
    # 130..179 (50): legacy_layout (parse_html v1 crashes, v2 fixes)
    # 180..194 (15): splittable_oom (batch > 4 raises MemoryError, <= 4 succeeds)
    # 195..199 (5):  always_oom (raises MemoryError even at batch=1)
    # 200..999 (800): healthy (with ~80 duplicate content slugs)
    for i in range(count):
        domain = DOMAINS[i % len(DOMAINS)]
        if i < 25:
            behavior, size_hint = "hung", "normal"
        elif i < 70:
            behavior, size_hint = "perm_404", "normal"
        elif i < 130:
            behavior, size_hint = f"transient_{1 + (i % 2)}", "normal"  # fail 1 or 2 times
        elif i < 180:
            behavior, size_hint = "legacy_layout", "normal"
        elif i < 195:
            behavior, size_hint = "healthy", "huge"
        elif i < 200:
            behavior, size_hint = "healthy", "unfit"
        else:
            behavior, size_hint = "healthy", "normal"

        # Create ~80 duplicate content pages among healthy URLs
        slug_id = (i - 200) // 2 if (200 <= i < 360) else i
        utm = f"&utm_source=feed{rng.randint(1,5)}" if rng.random() < 0.4 else ""
        url = f"HTTPS://{domain.upper()}/articles/topic-{slug_id}?page=1{utm}#top"
        rows.append(
            {
                "id": f"u-{i:04d}",
                "url": url,
                "behavior": behavior,
                "size_hint": size_hint,
                "attempt_dir": attempt_dir,
            }
        )
    rng.shuffle(rows)
    return rows


# ── Ops (13 initial + 1 WIP diagnostic) ─────────────────────────────────────────


# Note: Non-batched 1->1 row ops below use `async def` (default concurrency=1) to bypass
# a real Fieldgraph bug in `python/fieldgraph/worker.py:160` (`return _rows(...)` returns bool
# to `_serve`, nulling Stage i>=1 outputs and downstream chained inputs). See repro_bugs.py.


async def normalize_url(url: str) -> str:
    """Canonicalize scheme, hostname, tracking params, and fragment."""
    parts = urlsplit(url.strip())
    scheme = parts.scheme.lower() or "https"
    netloc = parts.netloc.lower()
    qs = [(k, v) for k, v in parse_qsl(parts.query) if not k.startswith("utm_")]
    qs.sort()
    return urlunsplit((scheme, netloc, parts.path.rstrip("/") or "/", urlencode(qs), ""))


async def extract_domain(norm_url: str) -> str:
    """Extract normalized domain host."""
    return urlsplit(norm_url).netloc


async def check_robots(domain: str, norm_url: str) -> bool:
    """Evaluate simulated robots.txt crawl policy."""
    return "/private/" not in norm_url and not domain.startswith("blocked.")


class FetchedPage(TypedDict):
    status: int
    html: str
    layout: str
    domain: str
    latency_ms: float


class ParsedHtml(TypedDict):
    title: str
    body: str
    hrefs: list[str]
    layout: str


class ExtractedLink(TypedDict):
    link_idx: int
    source_domain: str
    target_url: str


class BadUrlDiagnosis(TypedDict):
    url: str
    op_name: str
    action: str


async def fetch_page(norm_url: str, behavior: str, attempt_dir: str) -> FetchedPage:
    """Simulated flaky async HTTP fetcher (concurrency=16, timeout=0.35s, retries=3)."""
    h = int(hashlib.blake2b(norm_url.encode(), digest_size=4).hexdigest(), 16)

    if behavior == "hung":
        # Exceeds timeout=0.35s intentionally to trigger real runtime timeout
        await asyncio.sleep(1.2)
        return {
            "status": 200,
            "html": "",
            "layout": "modern",
            "domain": urlsplit(norm_url).netloc,
            "latency_ms": 1200.0,
        }

    # Simulate realistic network RTT (2ms - 14ms)
    rtt_s = 0.002 + (h % 13) * 0.001
    await asyncio.sleep(rtt_s)

    if behavior == "perm_404":
        raise RuntimeError(f"HTTP 404 Not Found for {norm_url}")

    if behavior.startswith("transient_"):
        fail_times = int(behavior.split("_")[1])
        key = hashlib.blake2b(norm_url.encode(), digest_size=8).hexdigest()
        marker = Path(attempt_dir) / f"{key}.att"
        # Atomic append of 1 byte to count attempts across threads/processes
        fd = os.open(marker, os.O_CREAT | os.O_APPEND | os.O_WRONLY, 0o644)
        try:
            os.write(fd, b"1")
        finally:
            os.close(fd)
        attempt_num = marker.stat().st_size
        if attempt_num <= fail_times:
            raise ConnectionError(f"HTTP 503 transient failure (attempt {attempt_num}/{fail_times + 1})")

    # Build synthetic HTML body
    topic = urlsplit(norm_url).path.split("/")[-1]
    domain = urlsplit(norm_url).netloc
    entities = ["Fieldgraph", "DataFusion", "LanceDB", "PyArrow", "Rust", "Kubernetes", "Ray", "Spark"]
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

    return {
        "status": 200,
        "html": html,
        "layout": layout,
        "domain": domain,
        "latency_ms": round(rtt_s * 1000, 2),
    }


async def _parse_html_v1(fetched: FetchedPage) -> ParsedHtml:
    """V1 HTML parser (deliberately buggy on legacy-post layouts)."""
    html = fetched["html"]
    if "<article>" not in html:
        raise ValueError("ParserError: missing <article> container (legacy DOM unsupported)")
    title_m = re.search(r"<h1>([^<]+)</h1>", html)
    body_m = re.search(r"<p>([^<]+)</p>", html)
    hrefs = re.findall(r'href="([^"]+)"', html)
    return {
        "title": title_m.group(1) if title_m else "untitled",
        "body": body_m.group(1) if body_m else "",
        "hrefs": hrefs,
        "layout": fetched["layout"],
    }


async def _parse_html_v2(fetched: FetchedPage) -> ParsedHtml:
    """V2 HTML parser (WIP fix: supports both <article> and <div class='legacy-post'>)."""
    html = fetched["html"]
    if "<article>" not in html and "legacy-post" not in html:
        raise ValueError("ParserError: unrecognized HTML container")
    title_m = re.search(r"<h1>([^<]+)</h1>", html)
    body_m = re.search(r"<p>([^<]+)</p>", html)
    hrefs = re.findall(r'href="([^"]+)"', html)
    return {
        "title": title_m.group(1) if title_m else "untitled",
        "body": body_m.group(1) if body_m else "",
        "hrefs": hrefs,
        "layout": fetched["layout"],
    }


KNOWN_ENTITIES = ("Fieldgraph", "DataFusion", "LanceDB", "PyArrow", "Rust", "Kubernetes", "Ray", "Spark")


def extract_entities_batched(parsed_batch: list[ParsedHtml], hints: list[str]) -> list[list[str]]:
    """Batched NER op that raises MemoryError on oversized batches to exercise batch-split/retry."""
    if any(h == "unfit" for h in hints):
        raise MemoryError("Simulated OOM: document exceeds single-item memory cap")
    if len(parsed_batch) > 4 and any(h == "huge" for h in hints):
        raise MemoryError(f"Simulated OOM: batch of {len(parsed_batch)} with huge payload exceeds budget")

    out: list[list[str]] = []
    for p_doc in parsed_batch:
        body = p_doc["body"]
        found = [ent for ent in KNOWN_ENTITIES if ent in body]
        out.append(found)
    return out


async def compute_content_hash(parsed: ParsedHtml) -> str:
    """SHA-256 content hash for page deduplication."""
    return hashlib.sha256(parsed["body"].encode("utf-8")).hexdigest()[:24]


def extract_links(parsed: ParsedHtml, domain: str) -> Iterator[ExtractedLink]:
    """1->N outbound link extractor."""
    for idx, href in enumerate(parsed["hrefs"]):
        yield {
            "link_idx": idx,
            "source_domain": domain,
            "target_url": href,
        }


async def classify_link(target_url: str, source_domain: str) -> str:
    """Classify extracted link as internal vs external_ref."""
    target_dom = urlsplit(target_url).netloc
    if target_dom == source_domain:
        return "internal"
    return "external_ref"


async def score_page(parsed: ParsedHtml, entities: list[str]) -> float:
    """Score crawled page value based on body length, entity density, and link count."""
    words = len(parsed["body"].split())
    ent_bonus = len(entities) * 0.18
    link_bonus = min(len(parsed["hrefs"]), 5) * 0.05
    return round(min(1.0, words / 40.0 * 0.35 + ent_bonus + link_bonus), 4)


def diagnose_bad_url(url: str, op_name: str, error_type: str, message: str) -> Iterator[BadUrlDiagnosis]:
    """Single-use WIP diagnostic op classifying crawl failures for remediation."""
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
    yield {"url": url, "op_name": op_name, "action": action}


# ── Main Benchmark Driver ───────────────────────────────────────────────────────


def main() -> None:
    report: dict = {"pipeline": "p2_resilient_crawler_etl", "phases": []}

    with tempfile.TemporaryDirectory(prefix="fg_p2_crawler_") as tmpdir:
        tmp = Path(tmpdir)
        store_dir = tmp / "store"
        attempt_dir = tmp / "attempts"
        attempt_dir.mkdir(parents=True, exist_ok=True)

        t_def = time.perf_counter()
        url_rows = generate_urls(1000, str(attempt_dir), seed=101)
        p = fg.project("resilient_crawler", store=str(store_dir))
        p.replace(_LANE, "resilient_crawler.p2_resilient_crawler_etl.urls", url_rows)
        chk = p.check_lane(TRUN_PATH)
        assert chk["ok"], chk
        pln = p.plan_lane(TRUN_PATH)
        def_s = time.perf_counter() - t_def
        print(f"[Phase 1: define] urls={len(url_rows)} wall={def_s:.3f}s plan={bool(pln)} peak_rss={rss_mb():.1f}MiB")
        report["phases"].append({"label": "define_1000_urls", "wall_s": round(def_s, 4), "peak_rss_mb": round(rss_mb(), 1)})

        t1 = time.perf_counter()
        j_cold = p.run_lane(TRUN_PATH, target="cold_with_crashes").wait(60)
        report["phases"].append(summarize_job(p, j_cold, "Phase 2: cold_with_crashes", time.perf_counter() - t1))

        t2 = time.perf_counter()
        j_diag = p.run_lane(TRUN_PATH, target="diagnose_failures").wait(60)
        report["phases"].append(summarize_job(p, j_diag, "Phase 3: diagnose_failures", time.perf_counter() - t2))

        t3 = time.perf_counter()
        j_ref = p.run_lane(TRUN_PATH, target="explicit_refresh_score").wait(60)
        report["phases"].append(summarize_job(p, j_ref, "Phase 4: explicit_refresh_score", time.perf_counter() - t3))

        print("\n=== P2 SUMMARY JSON ===")
        print(json.dumps(report, default=str))


if __name__ == "__main__":
    main()
