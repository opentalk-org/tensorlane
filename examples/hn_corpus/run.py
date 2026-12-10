"""Fetch live Hacker News top stories and run the Fieldgraph NLP corpus pipeline on R2."""

from __future__ import annotations

import json
import os
import ssl
import time
import urllib.request
from pathlib import Path

import fieldgraph as fg

DIR = Path(__file__).resolve().parent
TRUN = str(DIR / "pipeline.trun")
TLANE = str(DIR / "pipeline.tlane")
STORE = os.environ.get("FG_STORE", "s3://training-data-eec/fieldgraph/ide-showcase")
PROJECT = os.environ.get("FG_PROJECT", "examples_showcase")
NS = f"{PROJECT}.hn_corpus"


def fetch_top_story_ids(limit: int = 50) -> list[dict[str, int]]:
    ca = "/etc/ssl/certs/ca-certificates.crt"
    ctx = ssl.create_default_context(cafile=ca) if os.path.isfile(ca) else ssl.create_default_context()
    url = "https://hacker-news.firebaseio.com/v0/topstories.json"
    ids = json.loads(urllib.request.urlopen(url, timeout=10, context=ctx).read())[:limit]
    return [{"_id": f"hn_{i}", "hn_id": int(i)} for i in ids]


def main() -> None:
    p = fg.project(PROJECT, store=STORE)
    rows = fetch_top_story_ids(limit=50)
    print(f"Seeding {len(rows)} live HN top story IDs into {NS}.hn_stories ...")
    p.upsert(TLANE, f"{NS}.hn_stories", rows)

    t0 = time.perf_counter()
    job = p.run_lane(TRUN, target="all")
    print(f"Submitted {job.id} — watch live in Run IDE!", flush=True)
    job.wait(timeout=180)
    print(f"Finished {job.id}: status={job.status} in {time.perf_counter() - t0:.2f}s")

    digest = p.get(TRUN, "corpus_digest")
    print("\nCorpus Digest:", digest)
    top = p.sql(TRUN, "SELECT hn_id, word_count, flesch, top_terms FROM top_articles LIMIT 8").to_pylist()
    print("\nTop Articles (by word count):")
    for r in top:
        print(
            f"  hn_{r['hn_id']} | {r['word_count']:5d} words | flesch={r['flesch']:6.1f} | {r['top_terms']}"
        )
    doms = p.sql(TRUN, "SELECT domain, link_count, story_count FROM trending_domains LIMIT 10").to_pylist()
    print("\nTop Outbound Domains:")
    for r in doms:
        print(f"  {r['domain']:30s} | {r['link_count']:3d} links across {r['story_count']} stories")


if __name__ == "__main__":
    main()
