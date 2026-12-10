"""Real Hacker News live corpus NLP ops (stdlib-only, zero API keys, zero mocks)."""

from __future__ import annotations

import asyncio
import json
import os
import re
import ssl
import sys
import urllib.parse
import urllib.request
from collections import Counter
from collections.abc import Iterator
from html.parser import HTMLParser
from pathlib import Path

_DIR = str(Path(__file__).resolve().parent)
if _DIR not in sys.path:
    sys.path.insert(0, _DIR)

from hn_types import CorpusDigest, OutLink, StoryMeta

_USER_AGENT = "Mozilla/5.0 (compatible; FieldgraphHNCorpus/1.0)"
_STOPWORDS = frozenset(
    {
        "the",
        "and",
        "for",
        "that",
        "this",
        "with",
        "from",
        "have",
        "are",
        "was",
        "were",
        "been",
        "will",
        "would",
        "could",
        "should",
        "about",
        "into",
        "their",
        "there",
        "which",
        "when",
        "what",
        "where",
        "your",
        "more",
        "some",
        "than",
        "then",
        "also",
        "just",
        "only",
        "over",
        "such",
        "other",
        "after",
        "most",
        "much",
        "very",
        "like",
        "make",
        "made",
        "many",
        "they",
        "them",
        "these",
        "those",
        "does",
        "dont",
        "cant",
        "not",
        "but",
        "you",
        "all",
        "can",
        "had",
        "has",
        "her",
        "his",
        "its",
        "our",
        "out",
        "who",
        "how",
        "why",
        "any",
        "one",
        "two",
        "new",
        "use",
        "using",
        "used",
        "via",
        "http",
        "https",
        "www",
        "com",
    }
)
_POS_WORDS = frozenset(
    {
        "fast",
        "clean",
        "simple",
        "great",
        "good",
        "better",
        "best",
        "improve",
        "improved",
        "efficient",
        "reliable",
        "open",
        "free",
        "secure",
        "scalable",
        "robust",
        "modern",
        "elegant",
        "useful",
        "helpful",
        "success",
        "win",
        "love",
        "awesome",
        "brilliant",
    }
)
_NEG_WORDS = frozenset(
    {
        "bug",
        "bugs",
        "broken",
        "fail",
        "failed",
        "failure",
        "slow",
        "crash",
        "error",
        "errors",
        "vulnerable",
        "vulnerability",
        "exploit",
        "leak",
        "breach",
        "bad",
        "worse",
        "worst",
        "deprecated",
        "bloated",
        "complex",
        "painful",
        "attack",
        "outage",
        "downtime",
        "risk",
    }
)
_WORD_RE = re.compile(r"[A-Za-z][A-Za-z'-]{1,}")
_VOWEL_GRP_RE = re.compile(r"[aeiouy]+")
_SENT_RE = re.compile(r"[.!?]+")


def _ssl_ctx() -> ssl.SSLContext:
    ca = "/etc/ssl/certs/ca-certificates.crt"
    if os.path.isfile(ca):
        return ssl.create_default_context(cafile=ca)
    return ssl.create_default_context()


def _http_get_sync(url: str, timeout: float = 8.0, max_bytes: int = 512_000) -> bytes:
    req = urllib.request.Request(
        url, headers={"User-Agent": _USER_AGENT, "Accept": "text/html,application/json,*/*"}
    )
    with urllib.request.urlopen(req, timeout=timeout, context=_ssl_ctx()) as resp:
        return resp.read(max_bytes)


def _domain_of(url: str) -> str:
    host = (urllib.parse.urlparse(url).hostname or "").lower()
    return host.removeprefix("www.")


async def fetch_hn_story(hn_id: int) -> StoryMeta:
    """Fetch live story metadata from the public Hacker News Firebase API."""
    url = f"https://hacker-news.firebaseio.com/v0/item/{hn_id}.json"
    raw = await asyncio.to_thread(_http_get_sync, url, 8.0, 64_000)
    data = json.loads(raw.decode("utf-8", errors="replace"))
    if not isinstance(data, dict) or data.get("deleted") or data.get("dead"):
        raise ValueError(f"HN item {hn_id} unavailable or deleted")
    story_url = str(data.get("url") or "").strip()
    return StoryMeta(
        title=str(data.get("title") or "").strip(),
        author=str(data.get("by") or "").strip(),
        score=int(data.get("score") or 0),
        comments=int(data.get("descendants") or 0),
        url=story_url,
        domain=_domain_of(story_url),
    )


async def fetch_article_html(meta: StoryMeta) -> str:
    """Fetch raw article HTML from the story URL (real HTTP errors raise into fg.errors)."""
    url = meta["url"]
    if not url:
        raise ValueError(f"Self-post has no external URL: {meta['title']!r}")
    raw = await asyncio.to_thread(_http_get_sync, url, 8.0, 512_000)
    return raw.decode("utf-8", errors="replace")


class _TextExtractor(HTMLParser):
    _SKIP = frozenset({"script", "style", "noscript", "svg", "nav", "footer", "header"})

    def __init__(self) -> None:
        super().__init__()
        self._skip_depth = 0
        self.chunks: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag.lower() in self._SKIP:
            self._skip_depth += 1

    def handle_endtag(self, tag: str) -> None:
        if tag.lower() in self._SKIP and self._skip_depth > 0:
            self._skip_depth -= 1

    def handle_data(self, data: str) -> None:
        if self._skip_depth == 0:
            s = data.strip()
            if s:
                self.chunks.append(s)


def extract_clean_text(html: str) -> str:
    """Strip scripts/styles/chrome and return normalized plain text."""
    parser = _TextExtractor()
    parser.feed(html)
    text = re.sub(r"\s+", " ", " ".join(parser.chunks)).strip()
    return text[:40_000]


class _LinkExtractor(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self._cur_href: str | None = None
        self._cur_text: list[str] = []
        self.links: list[tuple[str, str]] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag.lower() == "a":
            for k, v in attrs:
                if k.lower() == "href" and v:
                    self._cur_href = v.strip()
                    self._cur_text = []
                    break

    def handle_data(self, data: str) -> None:
        if self._cur_href is not None:
            self._cur_text.append(data)

    def handle_endtag(self, tag: str) -> None:
        if tag.lower() == "a" and self._cur_href is not None:
            anchor = re.sub(r"\s+", " ", "".join(self._cur_text)).strip()[:120]
            self.links.append((self._cur_href, anchor))
            self._cur_href = None
            self._cur_text = []


def extract_links(story_id: int, meta: StoryMeta, html: str) -> Iterator[OutLink]:
    """1->N generator emitting unique outbound HTTP(S) links found in the article HTML."""
    base_url = meta["url"]
    parser = _LinkExtractor()
    parser.feed(html)
    src_domain = _domain_of(base_url)
    seen: set[str] = set()
    emitted = 0
    for href, anchor in parser.links:
        if emitted >= 25:
            break
        full = urllib.parse.urljoin(base_url, href)
        parsed = urllib.parse.urlparse(full)
        if parsed.scheme not in ("http", "https") or not parsed.hostname:
            continue
        dom = _domain_of(full)
        if not dom or dom == src_domain or full in seen:
            continue
        seen.add(full)
        emitted += 1
        yield OutLink(story_id=story_id, domain=dom, href=full[:300], anchor=anchor)


def _syllables(word: str) -> int:
    w = re.sub(r"[^a-z]", "", word.lower())
    if len(w) <= 3:
        return 1
    w = w.removesuffix("e")
    return max(1, len(_VOWEL_GRP_RE.findall(w)))


def count_words(text: str) -> int:
    """Count alphabetic words in the cleaned article text."""
    return len(_WORD_RE.findall(text))


def score_flesch(text: str) -> float:
    """Compute Flesch Reading Ease score (higher = easier to read)."""
    words = _WORD_RE.findall(text)
    wc = len(words)
    if wc == 0:
        return 0.0
    sc = max(1, len([s for s in _SENT_RE.split(text) if s.strip()]))
    sylls = sum(_syllables(w) for w in words)
    return round(206.835 - 1.015 * (wc / sc) - 84.6 * (sylls / wc), 2)


def extract_top_terms(text: str) -> str:
    """Extract top 6 non-stopword TF keywords from the article."""
    lowers = [w.lower() for w in _WORD_RE.findall(text)]
    freq = Counter(w for w in lowers if len(w) >= 4 and w not in _STOPWORDS)
    return ", ".join(term for term, _ in freq.most_common(6))


def summarize_corpus(word_counts: Iterator[int]) -> CorpusDigest:
    """N->1 reducer summarizing total articles, total/avg/max word counts."""
    n = 0
    total_words = 0
    max_words = 0
    for wc in word_counts:
        if wc is None or wc < 50:
            continue
        n += 1
        total_words += wc
        max_words = max(max_words, wc)
    return CorpusDigest(
        articles=n,
        total_words=total_words,
        avg_words=round(total_words / n, 1) if n else 0.0,
        max_words=max_words,
    )
