import json

import pytest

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
