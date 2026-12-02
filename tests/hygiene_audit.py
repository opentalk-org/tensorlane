"""In-session xdist scheduling (slowest tests first) and shared error-text auditing for `test_hygiene.py`."""

import contextlib
import json
import os
import re
import time
from pathlib import Path

import pytest

SLOW = (
    "test_hygiene.py",
    "test_properties.py",
    "test_faults.py",
    "test_requests_scale.py",
    "test_robustness.py",
    "test_gc.py",
)
NEED = {"test_hygiene.py", "test_tables.py", "test_sql.py", "test_robustness.py", "test_project.py"}
AUDIT_TEST = "test_error_text_is_actionable_everywhere"
PROP_TEST = "test_every_public_name_is_exercised_and_validated"


def report_path(config) -> Path:
    base = config._tmp_path_factory.getbasetemp()
    return (base.parent if os.environ.get("PYTEST_XDIST_WORKER") else base) / "hygiene_errors.jsonl"


def configure_schedule(config, items, reached: int = 5) -> None:
    """Marks unreached MVPs, orders slow tests first for xdist, and wires in-session error auditing."""
    for item in items:
        mark = item.get_closest_marker("mvp")
        if mark and mark.args[0] > reached:
            item.add_marker(pytest.mark.skip(reason=f"needs MVP {mark.args[0]}"))
    if not os.environ.get("FG_HYGIENE"):
        files = {Path(i.fspath).name for i in items}
        if NEED <= files and any(PROP_TEST in i.nodeid for i in items):
            modes = config.getoption("modes").split(",")
            expected = {m: set() for m in modes}
            watched = {}
            for item in items:
                name = Path(item.fspath).name
                if name in (NEED - {"test_hygiene.py"}) or PROP_TEST in item.nodeid:
                    mode = getattr(getattr(item, "callspec", None), "params", {}).get("mode")
                    watched[item.nodeid] = mode
                    for m in [mode] if mode in expected else modes:
                        expected[m].add(item.nodeid)
            config._fg_error_audit = {"expected": expected, "watched": watched}

    order = {name: i + 1 for i, name in enumerate(SLOW)}
    audit = hasattr(config, "_fg_error_audit")

    def rank(item) -> int:
        if audit and AUDIT_TEST in item.nodeid:
            return 99
        return 0 if item.get_closest_marker("soak") else order.get(Path(item.fspath).name, 9)

    items.sort(key=rank)
    # xdist's initial chunk is 2 per worker: interleave the 4 slowest with fast non-tail items.
    if len(items) > 16:
        mid = [i for i in items[4:] if rank(i) < 99]
        tail = [i for i in items[4:] if rank(i) == 99]
        head = []
        for s in items[:4]:
            head.extend((s, mid.pop()))
        items[:] = head + mid + tail


@contextlib.contextmanager
def watch_item(item):
    audit = getattr(item.config, "_fg_error_audit", None)
    if not audit or item.nodeid not in audit["watched"]:
        yield
        return
    import test_hygiene

    test_hygiene.install_errors(str(report_path(item.config)))
    test_hygiene.DEPTH.audit, test_hygiene.DEPTH.mode = True, audit["watched"][item.nodeid]
    try:
        yield
    finally:
        test_hygiene.DEPTH.audit = False
        test_hygiene.record({"kind": "done", "nodeid": item.nodeid})


def collect_errors(config, mode: str) -> tuple[list[dict], bool] | None:
    audit = getattr(config, "_fg_error_audit", None)
    if not audit or mode not in audit["expected"]:
        return None
    report, want = report_path(config), audit["expected"][mode]
    end, rows, finished = time.monotonic() + 300, [], False
    while time.monotonic() < end:
        lines = report.read_text().splitlines() if report.exists() else []
        rows = [json.loads(line) for line in lines if line.strip()]
        if want <= {r["nodeid"] for r in rows if r.get("kind") == "done"}:
            finished = True
            break
        time.sleep(0.05)
    return [r for r in rows if r.get("kind") == "error" and r.get("mode") in (mode, None)], finished


def flat(values, depth: int = 0) -> list:
    out = []
    for v in values:
        if isinstance(v, (str, int)) or type(v).__name__ == "Column":
            out.append(v)
        elif isinstance(v, dict) and depth < 2:
            out += [*v, *flat(v.values(), depth + 1)]
        elif isinstance(v, (list, tuple)) and depth < 2:
            out += flat(v, depth + 1)
    return out


def rss_and_files(pids: set[int]) -> tuple[int, int]:
    rss = files = 0
    for pid in pids:
        try:
            rss += int(Path(f"/proc/{pid}/statm").read_text().split()[1]) * os.sysconf("SC_PAGE_SIZE")
            files += len(os.listdir(f"/proc/{pid}/fd"))
        except OSError:
            continue
    return rss, files


def check_errors(errors: list[dict], internals: re.Pattern) -> list[str]:
    bad = []
    for r in errors:
        words = set(re.findall(r"\w+", r["message"]))
        body = " ".join(w for w in r["message"].split() if w.strip('":,') not in r["names"])
        why = [
            "type not in errors.md" if not r["allowed"] else "",
            "internals" if internals.search(body) else "",
            "names nothing it was given" if not words & set(r["names"]) else "",
        ]
        if any(why):
            bad.append(f"{r['entry']} {r['type']} ({', '.join(w for w in why if w)}): {r['message'][:300]}")
    return bad
