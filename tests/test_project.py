import json

import pytest
from conftest import start_script

import fieldgraph as fg


def double(x: int) -> int:
    return x * 2


def triple(x: int) -> int:
    return x * 3


def files_outside(root, *dirs) -> set:
    out = set()
    for f in root.rglob("*"):
        if f.is_file() and not any(f.is_relative_to(d) for d in dirs):
            out.add(f)
    return out


@pytest.mark.embed_only
@pytest.mark.parametrize("registry", [True, False])
def test_local_project_uses_default_store_and_cache_dirs(home, monkeypatch, registry):
    if not registry:
        monkeypatch.setenv("FG_NO_REGISTRY", "1")
    p = fg.project("demo")
    store, cache = home / ".fieldgraph/demo", home / ".cache/fieldgraph/demo"
    assert p.name == "demo"
    assert (store / "_fieldgraph.json").is_file() and cache.is_dir()
    assert bool(files_outside(home, store, cache)) == registry


def test_store_root_holds_one_project(p, store):
    marker = json.loads((store / "_fieldgraph.json").read_text())
    assert 4 in marker.values()
    with pytest.raises(Exception, match=p.name):
        fg.project("intruder", store=str(store))


def test_one_definition_in_two_projects_is_no_clash(p, tmp_path):
    where = {"cluster": p._cluster} if p._cluster else {"store": str(tmp_path / "second")}
    q = fg.project("second", **where)  # in cluster mode, both projects share one cluster
    for project, fn, x in ((p, double, 1), (q, triple, 10)):
        t = project.table("items", [{"id": "a", "x": x}])
        t["y"] = fg.op(fn, name="shared")(t.x)
        assert project.run(t.y).wait(10).status == "succeeded"
    assert p.sql("SELECT y FROM items").to_pylist() == [{"y": 2}]
    assert q.sql("SELECT y FROM items").to_pylist() == [{"y": 30}]
    keys = [pr.sql("SELECT op_key FROM fg.ops WHERE name = 'shared'").to_pylist() for pr in (p, q)]
    assert keys[0] != keys[1]


@pytest.mark.embed_only
def test_a_process_that_dialed_the_host_takes_over_when_it_exits(tmp_path):
    store, go, more = tmp_path / "store", tmp_path / "go", tmp_path / "more"
    head = f"import os, time\nimport fieldgraph as fg\n\np = fg.project('h', store={str(store)!r})\n"
    wait = "while not os.path.exists({!r}):\n    time.sleep(0.01)\n"
    host = start_script(
        head + 'p.table("t", [{"id": 1}])\nprint("ready", flush=True)\n' + wait.format(str(go)),
        tmp_path / "a",
    )
    assert host.stdout.readline() == "ready\n"
    body = 't = p.table("t")\nt.append([{"id": 2}])\nprint("appended", flush=True)\n' + wait.format(str(more))
    body += 't.append([{"id": 3}])\nprint(p.sql("SELECT count(*) AS n FROM t").to_pylist()[0]["n"])\n'
    dialer = start_script(head + body, tmp_path / "b")
    assert dialer.stdout.readline() == "appended\n"
    go.touch()
    assert host.wait(timeout=30) == 0
    more.touch()
    out, err = dialer.communicate(timeout=60)
    assert (dialer.returncode, out) == (0, "3\n"), err


@pytest.mark.embed_only
def test_a_long_tmpdir_still_hosts_and_runs_workers(tmp_path):
    tmp = tmp_path / ("t" * max(1, 149 - len(str(tmp_path))))
    tmp.mkdir()
    code = f"import fieldgraph as fg\n\np = fg.project('l', store={str(tmp_path / 'store')!r})\n"
    code += "def double(x):\n    return x * 2\n\n\nt = p.table('t', [{'id': 1, 'x': 2}])\nt['y'] = fg.op(double)(t.x)\n"
    code += "print(p.run(t.y).wait(60).status, p.get(t.y))\n"
    out, err = start_script(code, tmp_path / "s", {"TMPDIR": str(tmp)}).communicate(timeout=60)
    assert out == "succeeded [4]\n", err[-2000:]
