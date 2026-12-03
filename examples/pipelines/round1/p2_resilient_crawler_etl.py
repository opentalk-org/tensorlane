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
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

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


def summarize_job(p: fg.Project, job: fg.Job, label: str, wall_s: float) -> dict:
    calls = p.sql(
        """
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
        """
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


async def fetch_page(norm_url: str, behavior: str, attempt_dir: str) -> dict:
    """Simulated flaky async HTTP fetcher (concurrency=16, timeout=0.35s, retries=3)."""
    h = int(hashlib.blake2b(norm_url.encode(), digest_size=4).hexdigest(), 16)

    if behavior == "hung":
        # Exceeds timeout=0.35s intentionally to trigger real runtime timeout
        await asyncio.sleep(1.2)
        return {"status": 200, "html": "", "layout": "modern", "latency_ms": 1200}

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


async def _parse_html_v1(fetched: dict) -> dict:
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


async def _parse_html_v2(fetched: dict) -> dict:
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


def extract_entities_batched(parsed_batch: list[dict], hints: list[str]) -> list[list[str]]:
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


async def compute_content_hash(parsed: dict) -> str:
    """SHA-256 content hash for page deduplication."""
    return hashlib.sha256(parsed["body"].encode("utf-8")).hexdigest()[:24]


def extract_links(parsed: dict, domain: str) -> Iterator[dict]:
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


async def score_page(parsed: dict, entities: list[str]) -> float:
    """Score crawled page value based on body length, entity density, and link count."""
    words = len(parsed["body"].split())
    ent_bonus = len(entities) * 0.18
    link_bonus = min(len(parsed["hrefs"]), 5) * 0.05
    return round(min(1.0, words / 40.0 * 0.35 + ent_bonus + link_bonus), 4)


async def diagnose_bad_url(url: str, op_name: str, error_type: str, message: str) -> str:
    """Single-use WIP diagnostic op classifying crawl failures for remediation."""
    if "Timeout" in error_type or "timeout" in message.lower():
        return "ACTION:blocklist_slow_origin"
    if "404" in message:
        return "ACTION:prune_dead_url"
    if "MemoryError" in error_type:
        return "ACTION:route_to_highmem_worker"
    if "legacy DOM" in message or "ParserError" in message:
        return "ACTION:fix_html_parser"
    return f"ACTION:investigate_{op_name}"


# ── Main Benchmark Driver ───────────────────────────────────────────────────────


def main() -> None:
    report: dict = {"pipeline": "p2_resilient_crawler_etl", "phases": []}

    with tempfile.TemporaryDirectory(prefix="fg_p2_crawler_") as tmpdir:
        tmp = Path(tmpdir)
        store_dir = tmp / "store"
        attempt_dir = tmp / "attempts"
        attempt_dir.mkdir(parents=True, exist_ok=True)

        # ── Phase 1: Define 1,000 URLs & 13-node Graph ──────────────────────────
        t_def = time.perf_counter()
        url_rows = generate_urls(1000, str(attempt_dir), seed=101)
        p = fg.project("resilient_crawler", store=str(store_dir))
        urls = p.table("urls", url_rows, doc="Seed URLs with simulated crawl behaviors.")

        urls["norm_url"] = fg.op(normalize_url)(urls.url)
        urls["domain"] = fg.op(extract_domain)(urls.norm_url)
        urls["allowed"] = fg.op(check_robots)(urls.domain, urls.norm_url)
        urls["fetched"] = fg.op(fetch_page, concurrency=16, timeout=0.35, retries=3)(
            urls.norm_url, urls.behavior, urls.attempt_dir
        )
        urls["parsed"] = fg.op(_parse_html_v1, name="parse_html", retries=1)(urls.fetched)
        urls["entities"] = fg.op(
            extract_entities_batched, batch=fg.Batch(max_items=32), retries=2
        )(urls.parsed, urls.size_hint)
        urls["content_hash"] = fg.op(compute_content_hash)(urls.parsed)
        score_op = fg.op(score_page)
        urls["score"] = score_op(urls.parsed, urls.entities)

        links = p.table(
            "links",
            fg.op(extract_links, key=None)(urls.parsed, urls.domain),
            doc="1->N outbound links from crawled pages.",
        )
        links["link_class"] = fg.op(classify_link)(links.target_url, links.source_domain)

        deduped_pages = p.view(
            "deduped_pages",
            """
            SELECT _id, norm_url, domain, content_hash, score
            FROM (
                SELECT _id, norm_url, domain, content_hash, score,
                       ROW_NUMBER() OVER (PARTITION BY content_hash ORDER BY _pos) AS rn
                FROM urls
                WHERE content_hash IS NOT NULL AND score IS NOT NULL
            ) sub
            WHERE rn = 1
            """,
            doc="Content-hash deduplicated crawled pages.",
        )
        domain_summary = p.view(
            "domain_summary",
            """
            SELECT domain AS _id,
                   count(*) AS unique_pages,
                   avg(score) AS avg_score
            FROM deduped_pages
            GROUP BY domain
            """,
            doc="Per-domain crawl rollup over deduplicated pages.",
        )
        ext_links = p.view(
            "external_links",
            "SELECT _id, _parent, source_domain, target_url FROM links WHERE link_class = 'external_ref'",
            doc="External outbound link graph.",
        )
        def_s = time.perf_counter() - t_def
        print(f"[Phase 1: define] urls={len(url_rows)} wall={def_s:.3f}s peak_rss={rss_mb():.1f}MiB")
        report["phases"].append({"label": "define_1000_urls", "wall_s": round(def_s, 4), "peak_rss_mb": round(rss_mb(), 1)})

        # ── Phase 2: Cold Run with Crashes, Timeouts & Batch-Split ──────────────
        t1 = time.perf_counter()
        j_cold = p.run(urls, links, deduped_pages, domain_summary, ext_links, name="cold_with_crashes").wait()
        cold_s = time.perf_counter() - t1
        report["phases"].append(summarize_job(p, j_cold, "Phase 2: cold_with_crashes", cold_s))

        # ── Phase 3: Ad-Hoc SQL Inspection of fg.errors, fg.calls & Outcomes ────
        t2 = time.perf_counter()
        err_summary = p.sql(
            """
            SELECT op, error_type, count(*) AS cnt
            FROM fg.errors
            WHERE job = $1
            GROUP BY op, error_type
            ORDER BY cnt DESC
            """,
            [j_cold.id],
        ).to_pylist()
        behavior_outcomes = p.sql(
            """
            SELECT behavior, size_hint,
                   count(*) AS total,
                   count(fetched) AS fetched_ok,
                   count(parsed) AS parsed_ok,
                   count(entities) AS entities_ok,
                   count(score) AS score_ok
            FROM urls
            GROUP BY behavior, size_hint
            ORDER BY behavior, size_hint
            """
        ).to_pylist()
        dedup_cnt = p.sql("SELECT count(*) AS n FROM deduped_pages").to_pylist()[0]["n"]
        ext_cnt = p.sql("SELECT count(*) AS n FROM external_links").to_pylist()[0]["n"]
        sql_s = time.perf_counter() - t2
        print(f"\n[Phase 3: inspect_errors_and_outcomes] wall={sql_s:.4f}s deduped={dedup_cnt} ext_links={ext_cnt}")
        for row in behavior_outcomes:
            print(f"  outcome: {row}")
        report["phases"].append(
            {
                "label": "inspect_sql_errors_outcomes",
                "wall_s": round(sql_s, 4),
                "err_summary": err_summary,
                "behavior_outcomes": behavior_outcomes,
                "deduped_pages": dedup_cnt,
                "external_links": ext_cnt,
            }
        )

        # ── Phase 4: Add Single-Use Diagnostic Op over Failed URLs ──────────────
        t3 = time.perf_counter()
        bad_urls_view = p.view(
            "bad_urls_diag",
            """
            SELECT e._id || ':' || e.op AS _id,
                   u.url,
                   e.op AS op_name,
                   e.error_type,
                   e.message
            FROM fg.errors e
            JOIN urls u ON u._id = e._id
            WHERE e.job = :job_id
            """,
            params={"job_id": j_cold.id},
            store=False,
            doc="Transient join of failed rows with seed URLs for error triage.",
        )
        diag_tbl = p.table(
            "error_diagnosis",
            fg.op(diagnose_bad_url)(
                bad_urls_view.url,
                bad_urls_view.op_name,
                bad_urls_view.error_type,
                bad_urls_view.message,
            ),
            doc="Diagnostic remediation actions for failed crawl URLs.",
        )
        j_diag = p.run(diag_tbl, name="diagnose_failures").wait()
        diag_s = time.perf_counter() - t3
        report["phases"].append(summarize_job(p, j_diag, "Phase 4: diagnostic_op", diag_s))
        diag_counts = p.sql(
            "SELECT value AS action, count(*) AS cnt FROM error_diagnosis GROUP BY value ORDER BY cnt DESC"
        ).to_pylist()
        print(f"  diagnostic actions: {diag_counts}")

        # ── Phase 5: Overwrite Broken parse_html Op + Recovery Rerun ────────────
        t4 = time.perf_counter()
        urls["parsed"] = fg.op(_parse_html_v2, name="parse_html", retries=1)(urls.fetched)
        urls["entities"] = fg.op(
            extract_entities_batched, batch=fg.Batch(max_items=32), retries=2
        )(urls.parsed, urls.size_hint)
        urls["content_hash"] = fg.op(compute_content_hash)(urls.parsed)
        score_op_v2 = fg.op(score_page)
        urls["score"] = score_op_v2(urls.parsed, urls.entities)
        links = p.table(
            "links",
            fg.op(extract_links, key=None)(urls.parsed, urls.domain),
            doc="1->N outbound links from crawled pages.",
        )
        links["link_class"] = fg.op(classify_link)(links.target_url, links.source_domain)

        j_fix = p.run(urls, links, deduped_pages, domain_summary, ext_links, name="recover_after_parser_fix").wait()
        fix_s = time.perf_counter() - t4
        report["phases"].append(summarize_job(p, j_fix, "Phase 5: overwrite_parse_html_recovery", fix_s))

        post_outcomes = p.sql(
            """
            SELECT behavior, size_hint,
                   count(*) AS total,
                   count(parsed) AS parsed_ok,
                   count(entities) AS entities_ok,
                   count(score) AS score_ok
            FROM urls
            GROUP BY behavior, size_hint
            ORDER BY behavior, size_hint
            """
        ).to_pylist()
        dedup_post = p.sql("SELECT count(*) AS n FROM deduped_pages").to_pylist()[0]["n"]
        print(f"  post-fix deduped_pages={dedup_post} (delta=+{dedup_post - dedup_cnt})")
        for row in post_outcomes:
            print(f"  post-fix outcome: {row}")

        # ── Phase 6: Explicit refresh= on score_page (column only; views trigger MAX_PERMITS panic) ──
        t5 = time.perf_counter()
        j_ref = p.run(urls.score, refresh=[score_op_v2], name="explicit_refresh_score").wait(timeout=20)
        ref_s = time.perf_counter() - t5
        report["phases"].append(summarize_job(p, j_ref, "Phase 6a: explicit_refresh_score_col", ref_s))

        t5b = time.perf_counter()
        j_ref_views = p.run(deduped_pages, domain_summary, name="refresh_downstream_views").wait(timeout=20)
        ref_views_s = time.perf_counter() - t5b
        report["phases"].append(summarize_job(p, j_ref_views, "Phase 6b: refresh_downstream_views", ref_views_s))

        print("\n=== P2 SUMMARY JSON ===")
        print(json.dumps(report, default=str))


if __name__ == "__main__":
    main()
