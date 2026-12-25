"""One outcome for every selected benchmark, including unavailable workloads."""

import json
from pathlib import Path

import pytest

# Each entry identifies a concrete dependency of the original test. A selection
# containing any of these exits nonzero, even when every runnable test passes.
BLOCKED = {
    "test_round_trips_of_live_paths[actor.call]": "no interactive actor RPC client",
    "test_round_trips_of_live_paths[actor.ckpt]": "no interactive actor checkpoint RPC",
    "test_many_small_appends_stay_fast": "no background compact job to wait for",
    "test_long_history_time_travel_is_flat": "requires table versions for a standalone editable root",
    "test_shared_memory_link_reaches_memcpy_floor": "client-to-host memfd link implemented; reference test still expects fg in-process API",
    "test_snapshot_and_lease_cost_under_5_percent": "no snapshot interval switch",
    "test_id_merge_join_cpu_per_round": "runs fg-coordinator's internal id_join Cargo test",
    "test_a_large_file_uploads_with_flat_memory": "no Path ingest API and insufficient space for the 13 GiB fixture",
}


def name(nodeid):
    return nodeid.rsplit("/", 1)[-1]


class Outcomes:
    def __init__(self, path):
        self.path = Path(path)
        self.rows = {}

    def pytest_configure(self, config):
        config.addinivalue_line("markers", "speed: opt-in performance tests")
        config.addinivalue_line("markers", "soak: long running speed tests")

    @pytest.hookimpl(trylast=True)
    def pytest_collection_modifyitems(self, config, items):
        runnable = []
        for item in items:
            reason = BLOCKED.get(item.name)
            case = name(item.nodeid)
            if reason:
                self.rows[case] = dict(status="blocked", reason=reason)
            else:
                runnable.append(item)
                self.rows[case] = dict(status="pending")
        if not config.option.collectonly:
            items[:] = runnable

    def pytest_runtest_logreport(self, report):
        if report.when != "call" and report.passed:
            return
        row = dict(status=report.outcome, seconds=round(report.duration, 3))
        if not report.passed:
            text = report.longreprtext
            if "TimeoutExpired" in text:
                row["status"] = "timeout"
            lines = [line for line in text.splitlines() if line.startswith("E ")]
            row["reason"] = (lines or [text])[-1][:250]
        self.rows[name(report.nodeid)] = row

    def pytest_sessionfinish(self, session, exitstatus):
        self.path.write_text(json.dumps(self.rows, indent=2) + "\n")
        if session.config.option.collectonly:
            return
        if any(row["status"] != "passed" for row in self.rows.values()) and not exitstatus:
            session.exitstatus = pytest.ExitCode.TESTS_FAILED

    def pytest_terminal_summary(self, terminalreporter):
        cases = [(case, r) for case, r in self.rows.items() if r["status"] == "blocked"]
        if not cases:
            return
        terminalreporter.write_sep("=", f"{len(cases)} blocked on Tensorlane")
        for case, row in cases:
            terminalreporter.write_line(f"{case}  {row['reason']}")
