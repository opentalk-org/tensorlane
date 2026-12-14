"""Fail when a file, crate, product total or test file exceeds its budget, or when fg-deps misses a
third-party crate of the workspace. Warn on product files under the minimum size.

Budgets: budget.toml (product) and docs/tests.md (one `path` — **N lines** entry per test file).
"""

import ast
import re
import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
APPS = {"fg", "fg-py", "fg-embed", "fg-deps", "fg-deps-dylib"}
FILE_MIN = 150
ENTRY_FILES = {"lib.rs", "main.rs", "build.rs", "__init__.py"}


def python_style(src: str) -> list[str]:
    """Formatter suppressions and dense comprehensions hide line count and read poorly: refuse both."""
    out = [
        f"line {i}: `# fmt: off/skip` is not allowed"
        for i, line in enumerate(src.splitlines(), 1)
        if re.search(r"#\s*fmt:\s*(off|skip)", line)
    ]
    comps = (ast.ListComp, ast.SetComp, ast.DictComp, ast.GeneratorExp)
    for n in ast.walk(ast.parse(src)):
        if isinstance(n, comps):
            inner = [m for m in ast.walk(n) if m is not n]
            if len(n.generators) > 1 or any(isinstance(m, comps + (ast.NamedExpr,)) for m in inner):
                out.append(f"line {n.lineno}: nested or multi-`for` comprehension (write a loop)")
    return out


def lines(p: Path) -> int:
    return len(p.read_text().splitlines())


def is_test(p: Path) -> bool:
    r = p.relative_to(ROOT).as_posix()
    return (
        p.name == "tests.rs"
        or p.name.endswith("_tests.rs")
        or "/tests/" in f"/{r}"
        or r.startswith(("crates/fg-testkit/", "benches/"))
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


def test_budgets() -> dict[str, int] | None:
    p = ROOT / "docs/tests.md"
    if not p.is_file():
        return None
    text = p.read_text()
    pairs = re.findall(r"^`([^`]+\.(?:rs|py))` — \*\*([\d,]+) lines\*\*", text, re.MULTILINE)
    helpers = text.split("## Shared helpers", 1)[1].split("\n## ", 1)[0]
    pairs += re.findall(r"^\| `([^`]+)`[^|]*\| [^|]+ \| ([\d,]+) \|", helpers, re.MULTILINE)
    out: dict[str, int] = {}
    for path, n in pairs:
        out[path] = out.get(path, 0) + int(n.replace(",", ""))
    return out


def build_scripts() -> set[Path]:
    out = set()
    for manifest in ROOT.glob("crates/*/Cargo.toml"):
        script = tomllib.loads(manifest.read_text())["package"].get("build")
        if isinstance(script, str):
            out.add((manifest.parent / script).resolve())
    return out


def missing_deps() -> list[str]:
    """Third-party workspace dependencies (no `path`) that crates/fg-deps does not list; pyo3 is
    and arrow-pyarrow are left out on purpose."""
    workspace = tomllib.loads((ROOT / "Cargo.toml").read_text())["workspace"]["dependencies"]
    third_party = {n for n, d in workspace.items() if not (isinstance(d, dict) and "path" in d)}
    listed = tomllib.loads((ROOT / "crates/fg-deps/Cargo.toml").read_text())["dependencies"]
    return sorted(third_party - {"pyo3", "arrow-pyarrow"} - set(listed))


def main() -> int:
    cfg = tomllib.loads((ROOT / "budget.toml").read_text())
    scripts = build_scripts()
    warnings: list[str] = []
    files = [
        p
        for p in [
            *ROOT.glob("crates/**/*.rs"),
            *ROOT.glob("python/**/*.py"),
            *ROOT.glob("tests/**/*.py"),
            *ROOT.glob("benches/**/*.py"),
        ]
        if "target" not in p.parts and ".venv" not in p.parts
    ]
    errors: list[str] = []
    used: dict[str, int] = {}
    tests_total = 0
    planned = test_budgets()
    test_used: dict[str, int] = {}
    for p in sorted(files):
        n, rel = lines(p), p.relative_to(ROOT).as_posix()
        if p.suffix == ".rs" and "rustfmt::skip" in p.read_text():
            errors.append(f"{rel}: #[rustfmt::skip] is not allowed (rustfmt.toml sets the one style)")
        if p.suffix == ".py":
            errors += [f"{rel}: {e}" for e in python_style(p.read_text())]
        if n > cfg["file_max"]:
            errors.append(f"{rel}: {n} lines > {cfg['file_max']} per file")
        if is_test(p):
            tests_total += n
            if planned is not None:
                key = (
                    rel
                    if rel in planned
                    else next((k for k in planned if rel.endswith("/" + k) or rel.startswith(k + "/")), None)
                )
                if key is None:
                    errors.append(f"{rel}: test file not planned in docs/tests.md")
                else:
                    test_used[key] = test_used.get(key, 0) + n
        elif (g := group(p)) is not None:
            if g not in cfg["product"]:
                errors.append(f"{rel}: no budget for {g}")
            used[g] = used.get(g, 0) + n
            if n < FILE_MIN and p.name not in ENTRY_FILES and p.resolve() not in scripts:
                warnings.append(f"{rel}: {n} lines < {FILE_MIN}; merge it with a file of its topic")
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
    errors += [f"crates/fg-deps/Cargo.toml: does not list {d}" for d in missing_deps()]
    for g in cfg["product"]:
        print(f"{g:16} {used.get(g, 0):6} / {cfg['product'][g]}")
    print(f"{'product':16} {total:6} / {cfg['target']} target, {cfg['cap']} cap")
    print(f"{'tests':16} {tests_total:6} / {cfg['test_cap']}")
    for w in warnings:
        print("WARN", w)
    for e in errors:
        print("FAIL", e, file=sys.stderr)
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
