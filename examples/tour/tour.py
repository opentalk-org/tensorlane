"""A tour of Fieldgraph that checks every feature which runs on one machine. Each section
builds part of one shop project, runs it and asserts what it computed; the tour fails at
the first wrong result.

    python examples/tour/tour.py test       # test mode: in-process, a temporary store
    python examples/tour/tour.py cluster    # a local cluster: fg server + fg node, tokens

Sections: shop.py (op shapes, views, @graph, a trainer, the cache, writers), kinds.py (blobs,
arrays, structs, Parquet), streams.py (follow, resume and rewind, DDP, a feedback loop),
history.py (system tables, the job API, errors, the CLI), and on a cluster deploy.py
(uv envs, host policies, a client-owned store). `fg graph` gives the project's graph (what
the metrics viewer draws) after the first section and at the end.
"""

import argparse
import json
import os
import pathlib
import shutil
import tempfile
import time

import deploy
import history
import kinds
import shop
import streams
from modes import LocalCluster, TestMode, fg_cli

passed: list[str] = []


def check(what: str, ok: bool, detail: object = "") -> None:
    assert ok, f"{what}: {detail}"
    passed.append(what)
    print(f"  ok  {what}")


def graph(mode, p, *args: str) -> None:
    """`fg graph`: check it holds boxes and edges, and print how many and how many never ran."""
    g = json.loads(fg_cli("graph", *mode.where(p), *args, env=mode.env(p)))
    check(f"fg graph {' '.join(args)}".strip(), bool(g["boxes"]) and bool(g["edges"]), g)
    never = sum(1 for b in g["boxes"] if "run" in b and b["run"] is None)
    print(f"fg graph: {len(g['boxes'])} boxes, {len(g['edges'])} edges, {never} never run")


def main() -> None:
    args = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    args.add_argument("mode", choices=["test", "cluster"])
    mode_name = args.parse_args().mode
    os.chdir(pathlib.Path(__file__).parent)  # the client project: its code ships by reference
    tmp = pathlib.Path(tempfile.mkdtemp(prefix="fg-tour-"))
    mode = TestMode(tmp) if mode_name == "test" else LocalCluster(tmp)
    started = time.monotonic()
    try:
        p = mode.project("shop")
        fg_cli("secret", "set", "SHOP_API_KEY", env=mode.env(p), stdin="demo-key\n")  # sealed, for fg.secret

        print(f"── shop ({mode.name} mode)")
        g = shop.run(p, check)
        graph(mode, p, "--rows", "1")
        print("── kinds of values")
        kinds.run(p, check, tmp, g)
        print("── streaming")
        streams.run(p, check, tmp, g)
        print("── history and control")
        history.run(p, check, tmp, g, mode)
        if mode.name == "cluster":
            print("── deployment")
            deploy.run(p, check, tmp, mode)
        graph(mode, p)
        edit = g.jobs[-1]  # the shop run after an edit: what it ran
        graph(mode, p, edit.id, "--rows", "0")
    finally:
        mode.close()
        shutil.rmtree(tmp, ignore_errors=True)
    print(f"tour passed: {len(passed)} checks in {time.monotonic() - started:.0f}s ({mode.name} mode)")


if __name__ == "__main__":
    main()
