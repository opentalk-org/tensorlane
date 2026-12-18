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
    functions: dict[str, tuple[int, str, bool]] = field(default_factory=dict)

    def link(self, label: str, line: int) -> str:
        return f"[`{label}`](../{self.path}#L{line})"

    def function(self, node: Node, owner="", trait=False):
        symbol = f"{owner}::{name(node)}" if owner else name(node)
        declaration = signature(node).replace(f"fn {name(node)}", f"fn {symbol}", 1)
        self.functions[symbol] = node.start_point.row + 1, declaration, trait

    def methods(self, node: Node):
        trait = node.type == "trait_item"
        if trait:
            owner = name(node)
        else:
            if node.child_by_field_name("trait"):
                return  # The interface already lists these methods.
            owner = text(node.child_by_field_name("type")).split("<")[0]
            if owner not in self.types:
                return
        for child in node.child_by_field_name("body").named_children:
            if child.type in ("function_item", "function_signature_item") and (trait or public(child)):
                self.function(child, owner, trait)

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
                    label = item.child_by_field_name("alias") or item.child_by_field_name("name") or item
                    self.reexports[text(label)] = line
        for node in items:
            if node.type == "impl_item" or (public(node) and node.type == "trait_item"):
                self.methods(node)
            if node.type == "function_item" and public(node):
                self.function(node)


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
    return cargo["package"]["name"], api


# Paths describe boundaries. Signatures and link destinations always come from Rust.
# Each hop identifies the owner even when several crates have a method with the same name.
PATHS = [
    ("Host startup", "cli.project lang.Frontend::new coord.Coordinator::new",
     "One owner and a checked compiler hook per project."),
    ("Authorize", "server.Registry::authorize", "Borrow the owner and the trusted Caller."),
    ("Compile", "server.SourcePolicy::compile_at server.SourcePolicy::verify repo.Repository::at_commit server.CompilerHook::compile lang.Frontend::compile",
     "Verify provenance before opening a snapshot. Compilation pairs the graph with local names."),
    ("SQL typing", "lang.SqlLogicalValidator::validate sql.Logical::validate_view",
     "Only normalized SQL and input schemas reach the validator."),
    ("Select", "plan.PlanRequest::bind",
     "Resolve targets and optional cache directives before dropping display names."),
    ("Prepare", None,
     "Both paths use [owner preparation](../crates/tl-coord/src/owner.rs). The owner keeps DerivedKeys and sends one ProbeSpec."),
    ("Preview", "coord.Coordinator::plan", "Return PlanSummary. No scheduling."),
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
    ("Historical read", "plan.resolve_historical",
     "Use the archived KEEP map to resolve names against the selected commit."),
    ("SQL", "cli.query coord.Coordinator::query sql.Engine::query store.ArtifactReader::scan",
     "Check store identities first. The reader supplies batches on demand."),
    ("GC preview", "cli.collect coord.Coordinator::collect store.Maintenance::inventory gc.RetentionPolicy::plan_gc",
     "Preview ends with a logical plan."),
    ("GC apply", "store.apply_gc store.Maintenance::exclusive store.Reclaimer::tombstone store.Reclaimer::delete",
     "Fence on the inventory epoch. Only a committed tombstone permits deletion."),
]


def preparation(catalog: Api) -> list[str]:
    """The owner chooses the order of catalog operations and pure planning steps."""
    file = ROOT / "crates/tl-coord/src/owner.rs"
    root = PARSER.parse(file.read_bytes()).root_node

    def descend(node, kind):
        if node.type == kind:
            yield node
        for child in node.named_children:
            yield from descend(child, kind)

    body, = (n for n in descend(root, "function_item") if name(n) == "prepare")
    calls = []
    for node in descend(body, "call_expression"):
        call = text(node.child_by_field_name("function"))
        if call.startswith("self.catalog."):
            suffix = "::" + call.removeprefix("self.catalog.")
            symbol, = (key for key, (_, _, trait) in catalog.functions.items()
                       if trait and key.endswith(suffix))
            calls.append(f"catalog.{symbol}")
        elif call.startswith("tl_plan::"):
            calls.append("plan." + call.removeprefix("tl_plan::"))
    return calls


def hop(crates: dict[str, Api], step: str) -> str:
    crate, symbol = step.split(".", 1)
    api = crates["tl-" + crate]
    line, _, _ = api.functions[symbol]
    return api.link(step, line)


def links(crates):
    return ", ".join(f"[{c[3:]}](#{c})" for c in sorted(crates)) or "—"


def render(crates: dict[str, Api]) -> str:
    out = [
        "# Tensorlane library API", "",
        "Regenerate with `uv run scripts/api.py`. [Source](../scripts/api.py) reads crate manifests and Rust syntax trees. "
        "Links open declarations, including type fields and trait bounds. Short names omit the common `tl-` prefix.", "",
        "These are current interfaces. The [storage design](storage.md) specifies the target providers, "
        "[publication transaction](storage.md#publication) and [recovery](storage.md#recovery-and-migration).", "",
        "## Operation paths", "",
        "```text",
        "verified Vfs ──→ lang ──→ Compilation { graph, names }",
        "                                      │",
        "selectors + cache directives ───→ plan.PlanRequest::bind",
        "                                      │",
        "                         coord owns preparation",
        "                     ┌────────────────┴───────────────┐",
        "                preview                            run",
        "              PlanSummary                Scheduler::start → decisions",
        "                                                │ dispatch",
        "                                     node → session → exec.Driver",
        "```", "",
        "Read each row left to right. The paths name the participating interfaces. [Assembly](architecture.md#assembly) shows which calls are wired today. "
        "A preview and a run each invoke preparation independently.", "",
        "| Operation | Calls and data flow | Ownership |", "| --- | --- | --- |",
    ]
    for title, steps, note in PATHS:
        sequence = preparation(crates["tl-catalog"]) if steps is None else steps.split()
        path = " → ".join(hop(crates, step) for step in sequence)
        out.append(f"| {title} | {path} | {note} |")
    out.extend(["", "## Crate dependencies", "",
                "Each arrow points from a library to a direct workspace dependency. Development dependencies are excluded. "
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
        for line, declaration, trait in api.functions.values():
            label = " *trait*" if trait else ""
            out.append(f"- {api.link(declaration, line)}{label}")
    return "\n".join(out) + "\n"


if __name__ == "__main__":
    crates = dict(read_crate(p) for p in sorted(ROOT.glob("crates/tl-*/Cargo.toml")))
    (ROOT / "docs/api.md").write_text(render(crates))
    print(f"{len(crates)} libraries, {sum(len(a.functions) for a in crates.values())} signatures")
