# /// script
# requires-python = ">=3.11"
# dependencies = ["tree-sitter==0.25.2", "tree-sitter-rust==0.24.0"]
# ///
"""Render the crate map from the public Rust declarations and production imports.

Run with uv run scripts/api.py. No build, generated workspace or installed CLI required.
"""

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

    def link(self, label: str, line: int, path: Path | None = None) -> str:
        return f"[`{label}`](../{path or self.path}#L{line})"

    def function(self, node: Node, path: Path, owner="", trait=False):
        label = self.aliases.get(name(node), name(node)) if not owner else name(node)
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
        """
        for node in filter(public, items):
            line = node.start_point.row + 1
            if node.type in {"struct_item", "enum_item", "type_item", "const_item", "trait_item"}:
                self.types[name(node)] = line
            elif node.type == "use_declaration":
                argument = node.child_by_field_name("argument")
                group = argument.child_by_field_name("list")
                for item in group.named_children if group else [argument]:
                    if item.type not in {"identifier", "scoped_identifier", "use_as_clause"}:
                        raise ValueError(f"Unindexed re-export at {self.path}:{line}")
                    original = item.child_by_field_name("path") if item.type == "use_as_clause" else item
                    local = text(original).split("::")[-1]
                    alias = item.child_by_field_name("alias")
                    if alias:
                        self.aliases[local] = text(alias)
                    self.reexports[text(alias) if alias else local] = line
        self.declarations(items, self.path)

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
    api = Api(path.relative_to(ROOT), summary, {d for d in deps if d.startswith("tl-")})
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
        api.declarations(items, module.relative_to(ROOT))
    return cargo["package"]["name"], api


# Paths describe boundaries. Signatures and link destinations always come from Rust.
# Each hop identifies the owner even when several crates have a method with the same name.
PATHS = [
    ("Initialize", "cli.repository_tool repo.init", "Write missing starter files and effective ignore rules."),
    ("Local host", "server.serve_local storage.Local::open store.Store::open coord.Project::new",
     "For a new catalog use Store::create. Recover before accepting connections."),
    ("Authorize", "server.Registry::authorize", "Borrow the selected project and bind a trusted Caller."),
    ("Preview", "cli.local_plan repo.GitRepository::proposal cli.Session::plan coord.Project::plan",
     "One session request. Return api::PlanSummary after preparation."),
    ("Compile", "repo.GitRepository::at_preview lang.project_manifest repo.GitRepository::mount_preview lang.Frontend::compile",
     "Check pins and compile the immutable source with the schema validator."),
    ("SQL typing", "lang.SqlLogicalValidator::validate sql.validate_view",
     "Only normalized SQL and input schemas reach the validator."),
    ("Select", "plan.PlanRequest::bind plan.PlanRequest::base_nodes store.Catalog::base",
     "Historical comparisons read the seed header before binding, then load selected nodes."),
    ("Prepare", "plan.PlanRequest::additional_nodes store.Catalog::load_selected plan.derive_keys store.Catalog::probe plan.finalize_plan",
     "[Owner preparation](../crates/tl-coord/src/owner.rs) loads additional nodes only when necessary and issues one probe."),
    ("SQL", "cli.local_sql cli.Session::sql coord.Project::sql store.Store::read_branch sql.Engine::query store.ArtifactReader::scan",
     "Keep the snapshot protected while streaming Arrow results."),
    ("Historical names", "plan.resolve_historical", "Rebind names through the stored KEEP map."),
    ("Health", "cli.Session::watch coord.Project::health", "Library subscription to the current project state."),
    ("Assembly preview", "cli.project coord.Coordinator::plan", "Library fixtures supply a bound request and providers."),
    ("Run", "coord.Coordinator::start_run coord.Scheduler::start",
     "Start from a captured GitRun. A stale plan hash fails before admission."),
    ("Node startup", "cli.node node.ComputeHost::bind node.WorkerEvents::heartbeat",
     "Install feedback before advertising capacity."),
    ("Dispatch", "coord.StartedRun::dispatch coord.Dispatch::assign",
     "Validate the lease and revision. Admission and completion are separate events."),
    ("Worker", "cli.execute_compute node.WorkerProfile::from_compute node.WorkerPool::acquire exec.Driver::execute",
     "Validate before acquiring a session. The driver receives a borrowed Task."),
    ("Execution contract", "exec.Machine::start exec.Machine::step",
     "A borrowed Task and successive input events yield actions. A driver supplies I/O."),
    ("Progress contract", "coord.ActiveJob::accept coord.RunJournal::record",
     "Only validated events can enter the journal."),
    ("Publication contract", "coord.Scheduler::transition store.PublicationStore::publish",
     "A publish decision carries run results. The owner must build the manifest and fence the write."),
    ("GC preview", "cli.collect coord.Coordinator::collect store.Maintenance::inventory gc.RetentionPolicy::plan_gc",
     "Preview ends with a logical plan."),
    ("GC apply", "store.apply_gc store.Maintenance::exclusive store.Reclaimer::tombstone store.Reclaimer::delete",
     "Fence on the inventory epoch. Only a committed tombstone permits deletion."),
]


def hop(crates: dict[str, Api], step: str) -> str:
    crate, symbol = step.split(".", 1)
    api = crates["tl-" + crate]
    path, line, _, _ = api.functions[symbol]
    return api.link(step, line, path)


def links(crates):
    return ", ".join(f"[{c[3:]}](#{c})" for c in sorted(crates)) or "—"


def render(crates: dict[str, Api]) -> str:
    out = [
        "# Tensorlane library API", "",
        "Regenerate with `uv run scripts/api.py`. The [generator](../scripts/api.py) reads manifests and Rust syntax trees. "
        "It indexes library root declarations, re-exports and their methods. Links open the source. "
        "Short names omit `tl-`. See also the [launcher](../crates/tl/src/main.rs) and "
        "the public [work cursor](../crates/tl-coord/src/ranges.rs).", "",
        "## Operation paths", "",
        "The [local host](architecture.md#assembly) serves preview, SQL and health. "
        "The rows from **Assembly preview** onward describe library contracts exercised with supplied components. "
        "The [command guide](cli.md#commands) lists which operations the binary exposes.", "",
        "| Operation | Calls and data flow | Ownership |", "| --- | --- | --- |",
    ]
    for title, steps, note in PATHS:
        path = " → ".join(hop(crates, step) for step in steps.split())
        out.append(f"| {title} | {path} | {note} |")
    out.extend(["", "## Crate dependencies", "",
                "Each arrow points from a library to a direct workspace dependency. The map includes optional imports and excludes development dependencies. The [launcher](../crates/tl/Cargo.toml) disables the [CLI assembly feature](../crates/tl-cli/Cargo.toml). "
                "The [Python worker](runtime.md#native-python-worker) loads `tl-python` at runtime, so it appears as a standalone node.", "",
                "```mermaid", "flowchart LR"])
    for crate, api in crates.items():
        if api.dependencies:
            targets = " & ".join(sorted(api.dependencies))
            out.append(f"    {crate} --> {targets}")
        elif not any(crate in other.dependencies for other in crates.values()):
            out.append(f"    {crate}")
    out.extend(["```", "", "| Library | Imports | Imported by |", "| --- | --- | --- |"])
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
    crates = dict(read_crate(p) for p in sorted(ROOT.glob("crates/tl-*/Cargo.toml")))
    (ROOT / "docs/api.md").write_text(render(crates))
    print(f"{len(crates)} libraries, {sum(len(a.functions) for a in crates.values())} signatures")
