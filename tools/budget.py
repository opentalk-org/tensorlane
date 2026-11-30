"""Fail when a file, crate, product total or test file exceeds its budget.

Budgets: budget.toml (product) and docs/tests.md (one `path` — **N lines** entry per test file).
"""

import re
import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
APPS = {"fg", "fg-py", "fg-embed"}


def lines(p: Path) -> int:
    return len(p.read_text().splitlines())


def is_test(p: Path) -> bool:
    r = p.relative_to(ROOT).as_posix()
    return (
        p.name == "tests.rs"
        or p.name.endswith("_tests.rs")
        or "/tests/" in f"/{r}"
        or r.startswith("crates/fg-testkit/")
        or r.startswith("benches/")
        or (p.suffix == ".py" and p.name.startswith("test_"))
        or p.name == "conftest.py"
    )


def group(p: Path) -> str | None:
    parts = p.relative_to(ROOT).parts
    if parts[0] == "crates":
        return "apps" if parts[1] in APPS else parts[1]
    if parts[:2] == ("python", "fieldgraph"):
        return "python"
    return None


def test_budgets() -> dict[str, int]:
    text = (ROOT / "docs/tests.md").read_text()
    pairs = re.findall(r"^`([^`]+\.(?:rs|py))` — \*\*([\d,]+) lines\*\*", text, re.M)
    helpers = text.split("## Shared helpers", 1)[1].split("\n## ", 1)[0]
    pairs += re.findall(r"^\| `([^`]+)`[^|]*\| [^|]+ \| ([\d,]+) \|", helpers, re.M)
    out: dict[str, int] = {}
    for path, n in pairs:
        out[path] = out.get(path, 0) + int(n.replace(",", ""))
    return out


def main() -> int:
    cfg = tomllib.loads((ROOT / "budget.toml").read_text())
    files = [
        p
        for p in [*ROOT.glob("crates/**/*.rs"), *ROOT.glob("python/**/*.py"), *ROOT.glob("tests/**/*.py"), *ROOT.glob("benches/**/*.py")]
        if "target" not in p.parts and ".venv" not in p.parts
    ]
    errors: list[str] = []
    used: dict[str, int] = {}
    tests_total = 0
    planned = test_budgets()
    test_used: dict[str, int] = {}
    for p in sorted(files):
        n, rel = lines(p), p.relative_to(ROOT).as_posix()
        if n > cfg["file_max"]:
            errors.append(f"{rel}: {n} lines > {cfg['file_max']} per file")
        if is_test(p):
            tests_total += n
            key = next((k for k in planned if rel == k or rel.endswith("/" + k) or rel.startswith(k + "/")), None)
            if key is None:
                errors.append(f"{rel}: test file not planned in docs/tests.md")
            else:
                test_used[key] = test_used.get(key, 0) + n
        elif (g := group(p)) is not None:
            if g not in cfg["product"]:
                errors.append(f"{rel}: no budget for {g}")
            used[g] = used.get(g, 0) + n
    for k, n in test_used.items():
        if n > planned[k]:
            errors.append(f"{k}: {n} lines > {planned[k]} planned in docs/tests.md")
    for g, n in used.items():
        if n > cfg["product"].get(g, 0):
            errors.append(f"{g}: {n} lines > budget {cfg['product'][g]}")
    total = sum(used.values())
    if total > cfg["cap"]:
        errors.append(f"product total {total} > hard cap {cfg['cap']}")
    if tests_total > cfg["test_cap"]:
        errors.append(f"test total {tests_total} > cap {cfg['test_cap']}")
    for g in cfg["product"]:
        print(f"{g:16} {used.get(g, 0):6} / {cfg['product'][g]}")
    print(f"{'product':16} {total:6} / {cfg['target']} target, {cfg['cap']} cap")
    print(f"{'tests':16} {tests_total:6} / {cfg['test_cap']}")
    for e in errors:
        print("FAIL", e, file=sys.stderr)
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
