#!/usr/bin/env python3
"""Run guard reversions in an isolated workspace with the existing Cargo dependency cache."""
from pathlib import Path
import argparse
import os
import shutil
import subprocess
import tempfile

root = Path(__file__).resolve().parents[1]
# File, guard, replacement, integration suite, test that must fail.
cases = [
    ("tl-lang/src/leaf.rs", "let binding = dependency_label(&name, &labels);", "let binding = basename(&name);",
     "leaf", "swapped_same_named_helpers_change_identity"),
    ("tl-plan/src/planning.rs", "if req.expected_plan_hash.is_some_and(|h| h != plan_hash)", "if false",
     "planning", "dynamic_closure_and_cas"),
    ("tl-lang/src/call.rs", "if !self.same_domain(&row, &d)", "if false",
     "compiler", "explicit_row_domains_and_group_keys"),
    ("tl-lang/src/compiler.rs", "if vfs.text(&p).ok() != Some(s.as_str())", "if false",
     "showcase", "stale_codegen_and_manifest_drift_are_blocking"),
    ("tl-lang/src/config.rs", "p.rev == d.rev", "true",
     "showcase", "stale_codegen_and_manifest_drift_are_blocking"),
    ("tl-graph/src/graph.rs", "slot.clone(),", "String::new(),",
     "contracts", "lineage_is_framed_and_slot_tagged"),
    ("tl-work/src/resolved.rs", "if units.insert(key, artifact).is_some()", "if { units.insert(key, artifact); false }",
     "resolved", "duplicate_units_are_not_silently_overwritten"),
    ("tl-graph/src/graph.rs", "if !same_outputs(&prior.outputs, &node.outputs)", "if false",
     "contracts", "rejected_duplicate_does_not_change_persistence"),
    ("tl-lang/src/scope.rs", "inputs.insert(slot.clone(), table.columns[c].clone());", "",
     "contracts", "stop_dependency_changes_identity_but_names_do_not"),
    ("tl-lang/src/source.rs", "let source = t.row.target();",
     "let source = tl_graph::TargetPort { node: t.row.node, port: None };",
     "contracts", "time_travel_distinguishes_outputs_of_one_loop"),
    ("tl-lang/src/compiler.rs", "e.context(&site)", 'invalid(format!("{site}: {e}"))',
     "contracts", "validation_retains_the_original_error_category_and_context"),
    ("tl-lang/src/query.rs", "Validation::Simple if analysis.complex", "Validation::Simple if false",
     "contracts", "checked_sql_requires_validation_for_expressions"),
    ("tl-lang/src/leaf/sources.rs", "bytes.is_ok() && old.bytes.get() == Some(bytes)", "bytes.is_ok()",
     "sources", "cached_syntax_rechecks_files_dependencies_and_locks"),
    ("tl-plan/src/planning/versions.rs", 'c.writer.as_ref().map(|w| format!("writer:{w}")).unwrap_or_default()', "String::new()",
     "versions", "changed_writer_invalidates_sql_even_with_identical_bytes"),
    ("tl-plan/src/work.rs", "actions.push(SliceAction::Unrefresh(expr.clone()));", "",
     "planning", "refresh_and_clear_are_ordered_per_row"),
    ("tl-plan/src/work.rs", "only_errors: *only_errors", "only_errors: false",
     "planning", "retry_filters_intersect_with_failure_selection"),
    ("tl-job/src/lib.rs", "self.lease.eviction_epoch == epoch", "true",
     "jobs", "committed_units_require_the_active_lease_and_exact_sequence"),
    ("tl-job/src/lib.rs", "if self.inputs.keys().ne(op.inputs.keys())", "if false",
     "jobs", "reject_extra_input_slots_mismatched_stages_and_wrong_units"),
    ("tl-coord/src/owner.rs", "if caller.store != self.store || provider != &self.store", "if provider != &self.store",
     "tl-cli/assembly", "admission_rejects_bad_store_revision_and_stale_hash"),
    ("tl-coord/src/owner.rs", "let (probe, inputs) = self.catalog.probe(&base, &spec).await?;",
     "self.catalog.probe(&base, &spec).await?; let (probe, inputs) = self.catalog.probe(&base, &spec).await?;",
     "tl-cli/assembly", "same_owner_path_for_local_and_hosted_projects"),
    ("tl-plan/src/planning.rs", "if base.destination.as_ref() != (!base.id.is_empty()).then_some(&base.id)", "if false",
     "tl-cli/assembly", "cached_follow_keeps_the_seed_and_fences_the_destination"),
    ("tl-coord/src/owner.rs", "|| lease.run != self.source.run_id", "",
     "tl-cli/assembly", "same_owner_path_for_local_and_hosted_projects"),
    ("tl-coord/src/owner.rs", "self.assignment.accepts(&event, live_epoch, next)", "self.assignment.accepts(&event, event.lease.eviction_epoch, next)",
     "handoff", "only_active_ordered_events_reach_the_journal"),
    ("tl-coord/src/owner.rs", "JobUpdate::LeaseLost => None", "JobUpdate::LeaseLost => next.checked_add(1)",
     "handoff", "terminal_event_closes_the_lease_before_journal_acknowledgment"),
    ("tl-store/src/lib.rs", "if plan.remove.is_empty()", "if false",
     "maintenance", "release_without_artifacts_still_checks_the_epoch"),
    ("tl-exec/src/lib.rs", "&& task.units.contains(unit)", "",
     "handoff", "reads_are_scoped_to_assigned_units_and_checkpoint_buckets"),
    ("tl-coord/src/owner.rs", "|| provider != &self.store", "",
     "tl-cli/assembly", "streams::bound_query_and_pipeline_view_only_read_on_demand"),
    ("tl-coord/src/owner.rs", "if views.iter().any(|view| view.store != &self.store)", "if false",
     "tl-cli/assembly", "streams::bound_query_and_pipeline_view_only_read_on_demand"),
    ("tl-coord/src/owner.rs", "if dry_run", "if false",
     "tl-cli/assembly", "maintenance::gc_checks_caller_and_stops_before_writes_on_preview"),
    ("tl-coord/src/owner.rs", "if plan.expected_epoch != graph.epoch", "if false",
     "tl-cli/assembly", "maintenance::rejects_stale_inventory_decisions_before_exclusive_access"),
    ("tl-node/src/lib.rs", "work.validate()?;", "",
     "tl-cli/assembly", "worker::validates_before_acquiring_a_worker_or_passing_borrowed_work"),
    ("tl-server/src/lib.rs", "self.verify(source)?;", "",
     "handoff", "only_compile_the_verified_commit"),
]


def run(directory, package, suite, test):
    unit = (directory / "crates" / package / "src/tests" / f"{suite}.rs").is_file()
    case = f"tests::{suite}::{test}" if unit else test
    target = ["--lib"] if unit else ["--test", suite]
    return subprocess.run(
        ["cargo", "test", "--offline", "--locked", "-p", package, *target, case, "--", "--exact"],
        env={**os.environ, "CARGO_TARGET_DIR": str(root / "target")},
        cwd=directory, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, check=False,
    )


def marker(suite, test):
    return f"{suite}::{test} failed on reversion and passed on restoration"


parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("--resume", type=Path, help="Completed prefix from an interrupted run of this checkout")
args = parser.parse_args()
completed = args.resume.read_text().splitlines() if args.resume else []
expected = [marker(suite, test) for _, _, _, suite, test in cases]
if completed != expected[:len(completed)] or len(completed) >= len(expected):
    parser.error("Expected an incomplete prefix from the same proof suite")

with tempfile.TemporaryDirectory() as tmp:
    project = Path(tmp)
    for name in ("Cargo.toml", "Cargo.lock", "rust-toolchain.toml"):
        shutil.copy(root / name, project)
    for name in ("crates", "docs/example", "contracts"):
        shutil.copytree(root / name, project / name)
    for rel, guard, replacement, suite, test in cases[len(completed):]:
        package, _, target = suite.rpartition("/")
        package = package or rel.split("/")[0]
        path = project / "crates" / rel
        original = path.read_text()
        if original.count(guard) != 1:
            raise SystemExit(f"Expected one guard in {rel} for {test}")
        path.write_text(original.replace(guard, replacement))
        result = run(project, package, target, test)
        path.write_text(original)
        if result.returncode == 0 or not any(
            f"test {name} ... FAILED" in result.stdout for name in (test, f"tests::{target}::{test}")
        ):
            raise SystemExit(result.stdout)
        restored = run(project, package, target, test)
        if restored.returncode or "1 passed" not in restored.stdout:
            raise SystemExit(restored.stdout)
        print(marker(suite, test), flush=True)
    print(f"Verified {len(cases)} guard reversions")
