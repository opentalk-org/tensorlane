"""Nothing forgotten: docs/sdk.md names every operation, command and route, and each SDK has every call it lists."""
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[4]


def source(folder, pattern):
    return "\n".join(path.read_text() for path in sorted((ROOT / folder).glob(pattern)))


def missing(tl):
    page = (ROOT / "docs/sdk.md").read_text()
    operations = re.search(r"^pub enum Operation \{\n(.*?)^\}", source("crates/tl-api/src", "lib.rs"), re.S | re.M)[1]
    for name in re.findall(r"^    ([A-Z]\w+)", operations, re.M):
        if f"`{name}`" not in page:
            yield f"operation {name} is not in docs/sdk.md"
    coverage = page[page.index("\n## Coverage\n") : page.index("\n## Acceptance\n")]
    commands = subprocess.run([tl, "--help"], check=True, capture_output=True, text=True).stdout
    commands = commands.split("Commands:\n")[1].split("\n\n")[0]
    hidden = re.findall(r"#\[command\((?:name = \"(\w+)\", )?hide = true\)\]\s+(\w+)", source("crates/tl-cli/src", "args*.rs"))
    assert len(hidden) > 5, hidden
    for name in re.findall(r"^  (\w+) ", commands, re.M) + [name or variant.lower() for name, variant in hidden]:
        if name != "help" and f"`{name}`" not in coverage.split("### Operations with")[0]:
            yield f"command {name} is not in docs/sdk.md"
    routes = "".join(path.read_text() for path in sorted((ROOT / "crates/tl-server/src").rglob("*.rs")))
    for route in sorted(set(re.findall(r'const \w+: &str = "(/v1/[\w/]+|/screen/)"', routes))):
        if f"`{route}" not in coverage:
            yield f"route {route} is not in docs/sdk.md"
    listed = page[page.index("\n## Calls\n") : page.index("\n### Left to the `tl` command\n")]
    cells = [line.split(" | ")[0] for line in listed.splitlines() if line.startswith("| `")]
    calls = {name for cell in cells for name in re.findall(r"\.(\w+)\(", cell)}
    assert len(calls) > 60, calls
    python, script, rust = source("py/tensorlane/sdk", "*.py"), source("js", "index.d.ts"), source("crates/tl-client/src", "*.rs")
    for name in sorted(calls):
        camel = re.sub(r"_(\w)", lambda found: found[1].upper(), name)
        for language, pattern, text in (
            ("Python", rf"def {name}\b", python),
            ("JavaScript", rf"\b{camel}(\(|<|: \()", script),
            ("Rust", rf"pub (async )?fn {name}\b", rust),
        ):
            if not re.search(pattern, text):
                yield f"{name} is missing in {language}"


def check(tl):
    found = list(missing(tl))
    assert not found, "\n".join(found)


if __name__ == "__main__":
    check(sys.argv[1])
