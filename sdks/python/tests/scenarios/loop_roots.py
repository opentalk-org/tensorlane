"""One loop assignment can use actors from several pinned import roots."""
import os
import subprocess

from sdk_project import kill_isolated_host, pipeline, repo
from sdk_retry import invoke
from scenarios.shared_actors import values

ACTOR = """
from rates import factor

class Count:
    def __init__(self, base: int):
        self.counter = base

    def __call__(self, x: int) -> int:
        self.counter += x * factor()
        return self.counter
"""


def mount(repo, dep, name, revision=None):
    url = f"https://github.com/example/{name}"
    subprocess.run(["git", "config", "--local", f"url.{dep}.insteadOf", url], cwd=repo, check=True)
    if revision:
        (repo / "tl.toml").write_text(f"[deps]\n{name}={{git='{url}',rev='{revision}'}}\n")


def install(repo, multiplier):
    (repo / "rates.py").write_text(f"def factor() -> int:\n    return {multiplier}\n")


def test_loop_actor_import_roots(repo, monkeypatch):
    monkeypatch.setenv("GIT_ALLOW_PROTOCOL", "file")
    monkeypatch.setenv("GIT_TERMINAL_PROMPT", "0")
    outer, inner = (repo.parent / name for name in ("outer", "inner"))
    for path in (outer, inner):
        # Initialize Git explicitly: implicit nested repositories are refused.
        subprocess.run(["git", "init", "-q", path], check=True)
        subprocess.run([os.environ["TL_BIN"], "init"], cwd=path, check=True)
    install(inner, 7)
    pipeline(inner, "let seed=[2]", ACTOR.replace("class Count:", "class Deep:"))
    first = invoke(inner, "run", "flow.tlane:seed")
    kill_isolated_host(inner)
    mount(outer, inner, "base", first["git_sha"])
    install(outer, 5)
    pipeline(outer, """
from "leaf.py" import Count
from "@base/leaf.py" import Deep
deterministic actor shared = Count(base=1)
deterministic actor nested = Deep(base=1)
let seed=[3]
""", ACTOR)
    second = invoke(outer, "run", "flow.tlane:seed")
    kill_isolated_host(outer)
    mount(repo, inner, "base")
    mount(repo, outer, "peer", second["git_sha"])
    install(repo, 3)
    pipeline(repo, """
import "@peer/flow.tlane" as peer
from "leaf.py" import Count
deterministic actor local = Count(base=1)
let raw=[2]
let result=loop(max_iters=2) {
    let x = local(raw.value)
    let y = peer.shared(x.value)
    let z = peer.nested(y.value)
    let w = local(z.value)
    return (x,y,z,w)
}
""", ACTOR)
    invoke(repo, "--locked", "check")
    targets = [f"result.{name}" for name in "xyzw"]
    args = ("run", "flow.tlane", *targets)
    cold = invoke(repo, *args)
    assert cold["status"] == "succeeded" and cold["leases"] == 2
    a = b = c = 1
    for _ in range(2):
        x = a + 2 * 3
        b += x * 5
        c += b * 7
        a = x + c * 3
    assert [values(repo, name) for name in targets] == [[x], [b], [c], [a]]
    kill_isolated_host(repo)
    assert invoke(repo, *args)["leases"] == 0
    kill_isolated_host(repo)
