# /// script
# requires-python = ">=3.11"
# dependencies = ["tree-sitter==0.25.2", "tree-sitter-rust==0.24.0"]
# ///
"""Render the crate map from the public Rust declarations and production imports.

Run with uv run scripts/api.py. No build, generated workspace or installed CLI required.
"""

import argparse
from dataclasses import dataclass, field
from pathlib import Path
import re
import tomllib

from tree_sitter import Language, Node, Parser
import tree_sitter_rust

ROOT = Path(__file__).resolve().parents[1]
PARSER = Parser(Language(tree_sitter_rust.language()))


def text(node: Node) -> str:
    return node.text.decode()


def public(node: Node) -> bool:
    return any(c.type == "visibility_modifier" and c.text == b"pub" for c in node.named_children)


def name(node: Node) -> str:
    return text(node.child_by_field_name("name"))


def export_errors(path: Path, source: bytes):
    """Check Rust declarations without matching examples, strings or comments."""
    items = PARSER.parse(source).root_node.named_children
    while items:
        node = items.pop()
        if not public(node):
            if node.type == "mod_item" and name(node) != "tests" and (body := node.child_by_field_name("body")):
                items.extend(body.named_children)
            continue
        location = f"{path}:{node.start_point.row + 1}"
        if node.type == "mod_item":
            yield f"{location} keep {name(node)} private and export its API from lib.rs"
        elif node.type == "use_declaration":
            arg = node.child_by_field_name("argument")
            # The worker SDK shares its timestamp dependency with user operations.
            if path == ROOT / "crates/worker/rs-worker/src/lib.rs" and text(arg) == "chrono":
                continue
            if "::" not in text(arg) or any(t.type in {"use_wildcard", "self"} for t, _ in exports(arg)):
                yield f"{location} re-export individual items by name"


def exports(item: Node):
    group = item if item.type == "use_list" else item.child_by_field_name("list")
    if group is None:
        original = item.child_by_field_name("path") if item.type == "use_as_clause" else item
        yield original, item.child_by_field_name("alias")
    else:
        for child in group.named_children:
            if child.type not in {"line_comment", "block_comment"}:
                yield from exports(child)


def signature(node: Node) -> str:
    """Keep arguments, generics, lifetimes and where clauses, omitting only the body."""
    body = node.child_by_field_name("body")
    raw = node.text if body is None else node.text[: body.start_byte - node.start_byte]
    line = " ".join(raw.decode().split()).removeprefix("pub ").rstrip(";")
    return line.replace("( ", "(").replace(", )", ")").replace(" )", ")").rstrip(",")


@dataclass
class Api:
    path: Path
    summary: str
    dependencies: set[str]
    types: dict[str, int] = field(default_factory=dict)
    reexports: dict[str, int] = field(default_factory=dict)
    functions: dict[str, tuple[Path, int, str, bool]] = field(default_factory=dict)
    aliases: dict[str, str] = field(default_factory=dict)
    modules: dict[str, Path] = field(default_factory=dict)

    def link(self, label: str, line: int, path: Path | None = None) -> str:
        return f"[`{label}`](../{path or self.path}#L{line})"

    def function(self, node: Node, path: Path, owner="", trait=False):
        label = name(node)
        if not owner and path != self.path:
            label = self.aliases.get(label, label)
        symbol = f"{owner}::{label}" if owner else label
        declaration = signature(node).replace(f"fn {name(node)}", f"fn {symbol}", 1)
        if symbol in self.functions:
            raise ValueError(f"Ambiguous declaration of {symbol} in {path}")
        self.functions[symbol] = path, node.start_point.row + 1, declaration, trait

    def methods(self, node: Node, path: Path):
        trait = node.type == "trait_item"
        if trait:
            owner = name(node)
        else:
            if node.child_by_field_name("trait"):
                return  # The interface already lists these methods.
            owner = text(node.child_by_field_name("type")).split("<")[0]
            owner = re.sub(r"^(?:(?:super|crate|self)::)+", "", owner)
        if path != self.path:
            owner = self.aliases.get(owner, owner)
        if owner not in self.types and owner not in self.reexports:
            return
        for child in node.child_by_field_name("body").named_children:
            if child.type in ("function_item", "function_signature_item") and (trait or public(child)):
                self.function(child, path, owner, trait)

    def scan(self, items: list[Node]):
        """Index public names at the crate root, including aliases and exported functions.

        >>> api = Api(Path("lib.rs"), "", set())
        >>> source = b"pub use shared::Sealed; pub use flow::{Channel as Tx, in_process};"
        >>> api.scan(PARSER.parse(source).root_node.named_children)
        >>> list(api.reexports)
        ['Sealed', 'Tx', 'in_process']
        >>> api.scan(PARSER.parse(b"pub use {flow::io::{Read, Write}, Net};").root_node.named_children)
        >>> list(api.reexports)[-3:]
        ['Read', 'Write', 'Net']
        >>> for path in ["super::Sealed", "crate::Sealed"]:
        ...     api = Api(Path("lib.rs"), "", set())
        ...     api.scan(PARSER.parse(source).root_node.named_children)
        ...     method = f"impl {path} {{ pub fn valid(&self) {{}} }}".encode()
        ...     api.declarations(PARSER.parse(method).root_node.named_children, Path("checks.rs"))
        ...     print(list(api.functions))
        ['Sealed::valid']
        ['Sealed::valid']
        """
        for node in filter(public, items):
            line = node.start_point.row + 1
            if node.type in {"struct_item", "enum_item", "type_item", "const_item", "trait_item"}:
                self.types[name(node)] = line
            elif node.type == "mod_item":
                self.modules[name(node)] = self.path.with_name(f"{name(node)}.rs")
            elif node.type == "use_declaration":
                argument = node.child_by_field_name("argument")
                for original, alias in exports(argument):
                    if original.type not in {"identifier", "scoped_identifier"}:
                        raise ValueError(f"Unindexed re-export at {self.path}:{line}")
                    local = text(original).split("::")[-1]
                    if alias:
                        self.aliases[local] = text(alias)
                    self.reexports[text(alias) if alias else local] = line
        self.declarations(items, self.path)

    def module(self, prefix: str, items: list[Node]):
        """Qualify symbols from a public module without exposing private sibling items.

        >>> api = Api(Path("lib.rs"), "", set())
        >>> api.scan(PARSER.parse(b"pub mod work; mod hidden;").root_node.named_children)
        >>> api.module("work", PARSER.parse(b"pub struct Page; impl Page {pub fn read() {}}").root_node.named_children)
        >>> list(api.functions)
        ['work::Page::read']
        """
        public_api = Api(self.modules[prefix], "", set())
        public_api.scan(items)
        for symbol, (path, line, declaration, trait) in public_api.functions.items():
            qualified = f"{prefix}::{symbol}"
            self.functions[qualified] = path, line, declaration.replace(
                f"fn {symbol}", f"fn {qualified}", 1), trait

    def declarations(self, items: list[Node], path: Path):
        for node in items:
            if node.type == "impl_item" or (public(node) and node.type == "trait_item"):
                self.methods(node, path)
            if node.type == "function_item" and public(node):
                label = self.aliases.get(name(node), name(node))
                if path == self.path or label in self.reexports:
                    self.function(node, path)


def read_crate(manifest: Path) -> tuple[str, Api]:
    cargo = tomllib.loads(manifest.read_text())
    path = manifest.parent / "src/lib.rs"
    source = path.read_bytes()
    root = PARSER.parse(source).root_node
    if root.has_error:
        raise ValueError(f"Unable to parse {path}")
    summary = " ".join(re.findall(r"^//! (.*)", source.decode(), re.MULTILINE))
    deps = {d.get("package", key) if isinstance(d, dict) else key
            for key, d in cargo.get("dependencies", {}).items()}
    api = Api(path.relative_to(ROOT), summary, {d for d in deps if d.startswith(("tl-", "rs-worker"))})
    api.scan(root.named_children)
    # Public types can have inherent methods in several private modules.
    for module in sorted(path.parent.rglob("*.rs")):
        if module == path or "tests" in module.parts:
            continue
        source = module.read_bytes()
        items = PARSER.parse(source).root_node.named_children
        # A syntax error in a private function can swallow all later declarations.
        # Resume at the next top-level item, preserving source line numbers.
        for item in items:
            if item.type == "ERROR":
                offset = source.index(b"\n", item.end_byte)
                prefix = b"\n" * source.count(b"\n", 0, offset)
                tail = PARSER.parse(prefix + source[offset:]).root_node
                items = [n for n in items if n.end_byte <= offset] + tail.named_children
                break
        relative = module.relative_to(ROOT)
        api.declarations(items, relative)
        if api.modules.get(module.stem) == relative:
            api.module(module.stem, items)
    return cargo["package"]["name"], api


# Paths describe boundaries. Signatures and link destinations always come from Rust.
# Each hop identifies the owner even when several crates have a method with the same name.
PATHS = [
    ("Initialize", "repo.init", "Write missing starter files and effective ignore rules."),
    ("Compile", "repo.GitRepository::at_preview lang.project_manifest repo.GitRepository::mount_preview lang.Frontend::compile",
     "Check pins and compile the immutable source with the schema validator."),
    ("Pipeline syntax", "syntax.lex syntax.parse syntax.format",
     "Read borrowed tokens, parse declarations or format source text."),
    ("Leaf inspection", "leaf.Sources::new leaf.inspect_in",
     "Resolve a Python or Rust symbol and its reachable code against the snapshot."),
    ("Editor", "lsp.Editor::request lang.Frontend::check_with",
     "Use diagnostics and source maps for editor responses, including incomplete documents."),
]


def hop(crates: dict[str, Api], step: str) -> str:
    crate, symbol = step.split(".", 1)
    api = crates["tl-" + crate]
    path, line, _, _ = api.functions[symbol]
    return api.link(step, line, path)


def links(crates):
    return ", ".join(f"[{c.removeprefix('tl-')}](#{c})" for c in sorted(crates)) or "—"


def dependency_graph(crates: dict[str, Api]) -> list[str]:
    out = ["```mermaid", "flowchart LR"]
    for crate, api in crates.items():
        if api.dependencies:
            targets = " & ".join(sorted(api.dependencies))
            out.append(f"    {crate} --> {targets}")
        elif not any(crate in other.dependencies for other in crates.values()):
            out.append(f"    {crate}")
    return [*out, "```"]


def crate_map(crates: dict[str, Api]) -> str:
    out = [
        "# Tensorlane library API", "",
        "Compare the imports below with the [dependency rules](crates/README.md#allowed-layer-edges). "
        "Run `uv run scripts/api.py` to refresh the graph or add `--full` to print the call paths and signatures.", "",
        "## Crate dependencies", "",
        "Arrows point to direct production dependencies, including optional imports.", "",
        *dependency_graph(crates), "",
        "| Library | Responsibility |", "| --- | --- |",
    ]
    for crate, api in crates.items():
        out.append(f'| <a id="{crate}"></a>[{crate}](../{api.path}) | {api.summary} |')
    return "\n".join(out) + "\n"


def render(crates: dict[str, Api], *, full: bool = False) -> str:
    if not full:
        return crate_map(crates)
    out = [
        "# Tensorlane library API", "",
        "Follow an operation to its Rust declarations or browse the [crate map](#crate-dependencies). "
        "Short names omit `tl-`. Run `uv run scripts/api.py` to refresh this index. "
        "Use `uv run scripts/api.py --full` to print all indexed types, re-exports and signatures.", "",
        "## Operation paths", "",
        "The [local host](architecture.md#assembly) serves preview, local runs, observation, history, SDK edits, SQL and health. "
        "The rows from **Assembly preview** onward describe library contracts exercised with supplied components. "
        "The [command guide](cli.md#commands) lists which operations the binary exposes.", "",
        "| Operation | Calls and data flow | Ownership |", "| --- | --- | --- |",
    ]
    for title, steps, note in PATHS:
        path = " → ".join(hop(crates, step) for step in steps.split())
        out.append(f"| {title} | {path} | {note} |")
    out.extend(["", "## Crate dependencies", "",
                "Each arrow points from a library to a direct workspace dependency. The map includes optional imports and excludes development dependencies. "
                "The [Python worker](crates/README.md#tl-python) loads `tl-python` at runtime, so it appears as a standalone node. "
                "Generated Rust leaves link `rs-worker`, whose only workspace import is the field conversion derive macro.", "",
                *dependency_graph(crates)])
    out.extend(["", "| Library | Imports | Imported by |", "| --- | --- | --- |"])
    for crate, api in crates.items():
        users = [c for c, a in crates.items() if crate in a.dependencies]
        out.append(f"| [{crate}](#{crate}) | {links(api.dependencies)} | {links(users)} |")
    for crate, api in crates.items():
        out.extend(["", f"## {crate}", f"{api.summary} [Source](../{api.path}) · [Map](#crate-dependencies)"])
        if api.types:
            out.append("\n**Types and constants** " + " · ".join(api.link(k, v) for k, v in api.types.items()))
        if api.reexports:
            out.append("\n**Re-exports** " + " · ".join(api.link(k, v) for k, v in api.reexports.items()))
        if api.functions:
            out.append("")
        for path, line, declaration, trait in api.functions.values():
            label = " *trait*" if trait else ""
            out.append(f"- {api.link(declaration, line, path)}{label}")
    return "\n".join(out) + "\n"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--full", action="store_true", help="print the detailed Markdown API to stdout")
    parser.add_argument("--check-exports", nargs="+", type=Path, help="check library source directories")
    args = parser.parse_args()
    if args.check_exports:
        errors = [error for root in args.check_exports for path in sorted(root.rglob("*.rs"))
                  if "tests" not in path.relative_to(root).parts
                  for error in export_errors(path.resolve(), path.read_bytes())]
        if errors:
            raise SystemExit("\n".join(errors))
        print(f"Verified explicit exports for {len(args.check_exports)} libraries")
        raise SystemExit(0)
    workspace = tomllib.loads((ROOT / "Cargo.toml").read_text())["workspace"]
    manifests = [ROOT / member / "Cargo.toml" for member in workspace["members"]]
    py_manifest = ROOT / "crates/worker/tl-python/Cargo.toml"
    if py_manifest.exists():
        manifests.append(py_manifest)
    crates = dict(sorted(read_crate(p) for p in manifests if (p.parent / "src/lib.rs").exists()))
    if args.full:
        print(render(crates, full=True), end="")
    else:
        (ROOT / "docs/api.md").write_text(render(crates))
        print(f"{len(crates)} libraries, {sum(len(a.functions) for a in crates.values())} signatures indexed")
