# /// script
# requires-python = ">=3.11"
# dependencies = ["pytest>=8", "moto[s3]==5.2.7", "flask", "flask-cors", "pyarrow>=18", "numpy>=2", "pylance==15.0.0"]
# ///
"""Run original Fieldgraph benchmarks through the Tensorlane test adapter."""

import json
import os
import re
import subprocess
import sys
import tempfile
import time
from collections import Counter
from contextlib import ExitStack
from pathlib import Path
from urllib.parse import urlsplit, parse_qs

import pytest

from adapter import Project, PIPELINE
from fixture import project, ROOT
from coverage_report import Outcomes

REF = "a4964b94474f97b9400ed37a7e6354f3b6b4225f"
FILES = subprocess.check_output(
    ["git", "ls-tree", "-r", "--name-only", REF, "benches/speed"], cwd=ROOT, text=True
).splitlines()


def operation(line):
    method, path = line.split(" ", 1)
    url = urlsplit(path)
    params = parse_qs(url.query, keep_blank_values=True)
    key = url.path.split("/", 2)[-1]
    if "list-type" in params:
        return "LIST", params.get("prefix", [""])[0]
    if "delete" in params:
        return "DELETE", ""
    return ("PUT" if method == "POST" else method), key


def store_budget(row):
    from test_rtt import cells
    # tx and M refer to internal catalog transactions and messages, outside
    # the HTTP proxy. Omitted object operations have a zero budget.
    names = dict(G="GET", H="HEAD", P="PUT", D="DELETE", L="LIST")
    spec = cells(row + ".local")[2]
    return {names[k]: int(v) for k,v in re.findall(r"\b([GHPLD])(\d+)\b",spec)}


def observe(proxy, timed, row, output, violations):
    budget = store_budget(row)
    series = iter(["tl", "tl", "plain", "plain"])

    def measure(fn, repeat, setup):
        system = next(series)
        readings = []

        def observed():
            offset = len(proxy.log)
            start = time.perf_counter()
            fn()
            readings.append(((time.perf_counter() - start) * 1000, offset, len(proxy.log)))

        best = timed(observed, repeat, setup)
        for ms, start, end in readings:
            actions = [operation(line) for line in proxy.log[start:end]]
            counts = Counter(x[0] for x in actions)
            result = dict(case=row, system=system, rtt_ms=round(proxy.delay * 2000),
                          ms=round(ms, 2), counts=counts, requests=actions)
            if system == "tl":
                result["store_budget"] = budget
                result["excess"] = counts - Counter(budget)
                if result["excess"]:
                    violations.append(dict(result["excess"]))
            print(json.dumps(result), file=output, flush=True)
        return best

    return measure


class Bridge:
    def __init__(self, output):
        self.output = output
        self.excess = []

    def pytest_collection_finish(self, session):
        for item in session.items:
            if item.name == "test_import_and_open_a_big_store":
                from stores import launch
                item.module.BUILD = launch("build")
                item.module.OPEN = launch("read")

    @pytest.hookimpl(wrapper=True)
    def pytest_runtest_call(self, item):
        self.excess.clear()
        result = yield
        assert not self.excess, f"store requests over budget for {item.name}: {self.excess}"
        return result

    @pytest.fixture(autouse=True, scope="module")
    @staticmethod
    def growth(request):
        if request.module.__name__ != "test_soak":
            yield
            return
        from growth import run_fixture
        with run_fixture(request.module):
            yield

    @pytest.fixture(autouse=True)
    def bindings(self, request, monkeypatch):
        import _kit
        import test_rtt

        stack = ExitStack()
        request.addfinalizer(stack.close)
        speed = request.module.__name__
        from cluster import KINDS, Cluster
        if request.node.name.startswith("test_ctrl_c_in_the_client"):
            import interrupts
            interrupts.bind(request,stack,monkeypatch)
            return
        if request.node.name in KINDS:
            def joined(tmp_path, monkeypatch, store=None, env=None, flags=None):
                return Cluster(stack, tmp_path, KINDS[request.node.name], store)
            monkeypatch.setattr(request.module,"cluster", joined)
            return
        if request.node.name == "test_one_changed_row_through_a_chain_is_flat":
            from chain import Chain
            root = request.getfixturevalue("tmp_path")
            monkeypatch.setitem(vars(test_rtt.fg),"project",lambda name, store: Chain(stack,name,root))
            return
        if request.node.name == "test_wide_rows_and_big_cells":
            monkeypatch.setattr(request.module,"__file__",str(Path(__file__).with_name("stores.py")))
            return
        if request.node.name == "test_many_concurrent_jobs":
            from many import Many
            monkeypatch.setattr(request.module,"cluster",lambda tmp_path, monkeypatch: Many(stack))
            return
        if request.node.name == "test_a_graph_of_1000_ops_plans_fast":
            from graph import Graph
            directory = request.getfixturevalue("tmp_path")
            monkeypatch.setitem(vars(test_rtt.fg),"project",lambda name, store: Graph(stack, name, directory))
            return
        if request.node.name == "test_an_edited_op_reruns_only_itself_and_what_it_changed":
            from edited import Edited
            monkeypatch.setitem(vars(test_rtt.fg),"project",lambda name, store: Edited(stack, name))
            return
        if speed == "test_incremental":
            source = Path(request.module.__file__).parent
            env = request.getfixturevalue("s3").env
            env["PYTHONPATH"] = os.pathsep.join(map(str, [source, source.parents[1] / "python"]))
            monkeypatch.setattr(request.module, "__file__", str(Path(__file__).with_name("incremental.py")))
            return
        if speed == "test_matrix":
            import matrix
            import shapes
            from functools import partial
            trace = request.node.name.endswith("_copies")
            monkeypatch.setattr(shapes, "measure", partial(matrix.measure, trace=trace))
            return
        if request.node.name == "test_link_reaches_line_rate_at_150ms":
            source = Path(request.module.__file__).parent
            repo = source.parents[1]
            paths = [source, repo / "python", repo / "tests"]
            monkeypatch.setenv("PYTHONPATH",os.pathsep.join(map(str,paths)))
            monkeypatch.setattr(request.module,"__file__",str(Path(__file__).with_name("link.py")))
            return
        if speed in {"test_link", "test_soak"}:
            return
        proxy = request.getfixturevalue("s3") if "s3" in request.fixturenames else None
        case = "one" if speed == "test_latency" else "throughput"
        if hasattr(request.node, "callspec") and "row" in request.node.callspec.params:
            case = request.node.callspec.params["row"]
            monkeypatch.setattr(_kit, "timed", observe(proxy, _kit.timed, case, self.output, self.excess))

        if request.node.name == "test_first_row_cold":
            cold = f"import sys; sys.path.insert(0, {str(Path(__file__).parent)!r}); import latency; latency.cold()"
            monkeypatch.setattr(request.module, "COLD", cold)

        if request.node.name == "test_cold_key_map_probe_at_scale":
            header = f"import sys; sys.path.insert(0, {str(Path(__file__).parent)!r})\n"
            state = str(request.getfixturevalue("tmp_path") / "state")
            launch = header + f"from recovery import open_store\np=open_store(sys.argv[1], {state!r})\n"
            probe = request.module.PROBE.removeprefix(request.module.OPEN)
            monkeypatch.setattr(request.module, "OPEN", launch)
            monkeypatch.setattr(request.module, "PROBE", launch + probe)
            return
        if case == "restore":
            from recovery import Recovery
            def cluster(tmp_path, monkeypatch, store):
                return Recovery(stack, f"http://127.0.0.1:{proxy.port}", store)
            monkeypatch.setattr(request.module, "cluster", cluster)
            return

        def open_project(name, store):
            endpoint = f"http://127.0.0.1:{proxy.port}" if proxy else None
            bucket = urlsplit(store).netloc
            if speed == "test_throughput" and proxy:
                from binary import Binary, PIPE
                return Binary(stack.enter_context(project(endpoint, bucket, PIPE, "")))
            if speed == "test_latency" and name in {"a","b"}:
                from latency import environment
                return environment(stack, name, Path(store).parent)
            if speed == "test_latency" and name == "cancel":
                from latency import Cancel
                return Cancel(stack,Path(store).parent)
            if speed == "test_latency" and name == "warm":
                from latency import first_project
                return first_project(stack, name, endpoint, bucket)
            if name == "defs":
                from latency import Definitions
                return Definitions(stack.enter_context(project(None, None, PIPELINE, test_rtt.OPS_SRC)))
            if speed in {"test_shapes", "test_actor_follow"}:
                from shape_cases import Shapes, definitions, OPS
                cli = stack.enter_context(project(endpoint, bucket, definitions(case), OPS))
                adapter = Shapes(cli, case)
                stack.callback(adapter.check_overlay)
                return adapter
            cli = stack.enter_context(project(endpoint, bucket, PIPELINE, test_rtt.OPS_SRC))
            return Project(cli, case)

        monkeypatch.setitem(vars(test_rtt.fg), "project", open_project)


def extract(root):
    paths = ["tests/conftest.py", "crates/fg-testkit/requests.txt", "python/fieldgraph/__init__.py"]
    paths += FILES
    for path in paths:
        target = root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(subprocess.check_output(["git", "show", f"{REF}:{path}"], cwd=ROOT))
    sys.path.insert(0, str(root / "python"))
    return [str(root / "benches/speed")]


def main():
    os.environ["FG_SOAK"] = "1"
    if not __debug__:
        raise RuntimeError("Enable Python assertions")
    output = Path(os.environ.get("TL_SPEED_OUT", "target/speed/reference.jsonl")).resolve()
    output.parent.mkdir(exist_ok=True, parents=True)
    for var, suffix in (("FG_SPEED_RESULTS", ".rtt"), ("FG_SPEED_TSV", ".tsv")):
        path = output.with_suffix(suffix)
        path.write_text("")
        os.environ[var] = str(path)
    with tempfile.TemporaryDirectory() as tmp, output.open("w") as stream:
        args = extract(Path(tmp))
        args += ["--basetemp", str(Path(tmp) / "scratch"),  "-p", "no:cacheprovider", "--tb=short"]
        return pytest.main([*args, *sys.argv[1:]], plugins=[Bridge(stream), Outcomes(output.with_suffix(".cases.json"))])


if __name__ == "__main__":
    sys.exit(main())
