#!/usr/bin/env python3
"""Verify Markdown links, anchors, and absence of stale architecture/doc references."""

import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent

EXPLICIT_DOC_FILES = [
    ROOT / "README.md",
    ROOT / "AGENTS.md",
    ROOT / "NEXT.md",
    ROOT / "editors/README.md",
    ROOT / "editors/vscode/README.md",
    ROOT / "benches/parity/DESIGN.md",
]

IGNORED_PARTS = {".venv", "node_modules", "target", ".git", ".pytest_cache"}

GLOB_DOC_FILES = [
    p
    for base in (ROOT / "docs", ROOT / "skills", ROOT / "pipelines", ROOT / "sdks")
    for p in sorted(base.rglob("*.md"))
    if not any(part in IGNORED_PARTS for part in p.parts)
]

# Superseded terms/paths that must not reappear in active documentation (case-insensitive).
BANNED_PATTERNS = [
    re.compile(r"\bcatalog\.sqlite\b", re.IGNORECASE),
    re.compile(r"\bhost\.sock\b", re.IGNORECASE),
    re.compile(r"\bhost\.lock\b", re.IGNORECASE),
    re.compile(r"\bruntime\.md\b", re.IGNORECASE),
    re.compile(r"\bsdk\.md\b", re.IGNORECASE),
    re.compile(r"\bstore\.cbor\b", re.IGNORECASE),
    re.compile(r"\bcompute leases\b", re.IGNORECASE),
    re.compile(r"\bhosted-sqlite-r2\b", re.IGNORECASE),
    re.compile(r"\b(?:docs/)?lang\.md\b", re.IGNORECASE),
    re.compile(r"\b(?:docs/)?execution\.md\b", re.IGNORECASE),
    re.compile(r"\b(?:docs/)?reference-pipelines\.md\b", re.IGNORECASE),
    re.compile(r"\bskill/SKILL\.md\b", re.IGNORECASE),
]

# Brittle :line citations to repo markdown docs (use #anchors instead).
LINE_CITE_RE = re.compile(
    r"(?:docs/[a-zA-Z0-9_/-]+|requirements|storage|architecture|language|cli|verification|NEXT|AGENTS)\.md:\d+"
)
INLINE_CODE_RE = re.compile(r"`[^`]*`")
# Supports one level of nested brackets inside link labels, e.g. [`[deps]`](#dependencies).
LINK_RE = re.compile(r"\[(?:[^\[\]]|\[[^\]]*\])+\]\(([^)]+)\)")
REF_DEF_RE = re.compile(r"^\s*\[[^\]]+\]:\s*(\S+)")
HTML_ANCHOR_RE = re.compile(r"""<a\s+(?:[^>]*?\s)?(?:id|name)=["']([^"']+)["']""", re.IGNORECASE)
FENCE_RE = re.compile(r"^\s*(`{3,}|~{3,})")


def slugify(heading: str) -> str:
    # GFM slugging: lowercase, strip inline code/emphasis markers (preserving literal `_`),
    # strip punctuation except `-` and `_`, and map each space 1-to-1 to `-`.
    s = heading.strip().lower()
    s = re.sub(r"[`*~]", "", s)
    s = re.sub(r"[^\w\s-]", "", s)
    return re.sub(r" ", "-", s)


def headings_for(path: pathlib.Path) -> set[str]:
    if not path.exists() or path.suffix != ".md":
        return set()
    out: set[str] = set()
    counts: dict[str, int] = {}
    fence: tuple[str, int] | None = None
    for line in path.read_text(errors="ignore").splitlines():
        fm = FENCE_RE.match(line)
        if fm:
            marker = fm.group(1)
            if fence is None:
                fence = (marker[0], len(marker))
                continue
            if marker[0] == fence[0] and len(marker) >= fence[1]:
                fence = None
                continue
        if fence is not None:
            continue
        for am in HTML_ANCHOR_RE.finditer(line):
            out.add(am.group(1))
        m = re.match(r"^#{1,6}\s+(.*)$", line)
        if m:
            slug = slugify(m.group(1))
            n = counts.get(slug, 0)
            counts[slug] = n + 1
            out.add(slug if n == 0 else f"{slug}-{n}")
    return out


def parse_target(raw: str) -> str:
    # Strip optional angle brackets and optional Markdown link title.
    s = raw.strip()
    if s.startswith("<") and ">" in s:
        return s[1 : s.index(">")].strip()
    return s.split()[0] if s else ""


def check_target(
    mf: pathlib.Path,
    rel: pathlib.Path,
    lineno: int,
    raw_target: str,
    heading_cache: dict[pathlib.Path, set[str]],
    errors: list[str],
) -> None:
    target = parse_target(raw_target)
    if not target or target.startswith(("http://", "https://", "mailto:", "t3-thread://")):
        return
    file_part, _, anchor = target.partition("#")
    dest = mf if not file_part else (mf.parent / file_part).resolve()
    if not dest.exists():
        errors.append(f"{rel}:{lineno}: missing link target `{target}`")
    elif anchor:
        if dest not in heading_cache:
            heading_cache[dest] = headings_for(dest)
        if anchor not in heading_cache[dest]:
            errors.append(f"{rel}:{lineno}: missing anchor `{target}`")


def main() -> int:
    errors: list[str] = []
    heading_cache: dict[pathlib.Path, set[str]] = {}
    checked = 0

    for mf in EXPLICIT_DOC_FILES:
        if not mf.exists():
            errors.append(f"{mf.relative_to(ROOT)}: explicit doc file missing")

    doc_files = [p for p in EXPLICIT_DOC_FILES if p.exists()] + GLOB_DOC_FILES

    for mf in doc_files:
        checked += 1
        rel = mf.relative_to(ROOT)
        fence: tuple[str, int] | None = None
        for lineno, line in enumerate(mf.read_text(errors="ignore").splitlines(), 1):
            fm = FENCE_RE.match(line)
            if fm:
                marker = fm.group(1)
                if fence is None:
                    fence = (marker[0], len(marker))
                elif marker[0] == fence[0] and len(marker) >= fence[1]:
                    fence = None

            # Always check banned terms and brittle :line citations, including inside code blocks.
            for pat in BANNED_PATTERNS:
                if pat.search(line):
                    errors.append(f"{rel}:{lineno}: stale reference matching `{pat.pattern}`")
            if LINE_CITE_RE.search(line):
                errors.append(f"{rel}:{lineno}: brittle `:line` citation to doc file (use #anchor)")

            if fence is not None:
                continue

            # Strip inline code spans outside brackets before checking links.
            ref_m = REF_DEF_RE.match(line)
            if ref_m:
                check_target(mf, rel, lineno, ref_m.group(1), heading_cache, errors)
                continue

            # Check inline links while ignoring links inside backtick code spans.
            scrubbed = re.sub(r"(?<!\[)`[^`]*`(?!\])", lambda m: " " * len(m.group(0)), line)
            for m in LINK_RE.finditer(scrubbed):
                check_target(mf, rel, lineno, m.group(1), heading_cache, errors)

    if errors:
        print(f"docs_check.py failed with {len(errors)} error(s):", file=sys.stderr)
        for err in errors:
            print(f"  {err}", file=sys.stderr)
        return 1

    print(f"docs_check.py: OK ({checked} markdown files checked)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
