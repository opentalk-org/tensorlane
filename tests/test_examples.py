"""The examples run as written: examples/minimal.py with a stand-in for `transformers`,
examples/speech/rl.py with toy versions of the helpers it leaves to the user (its
fieldgraph calls unchanged), and the tour in each mode."""

import os
import pathlib
import runpy
import subprocess
import sys
import textwrap
import time

import pytest

import fieldgraph as fg
from conftest import FG, MODES

ROOT = pathlib.Path(__file__).resolve().parents[1]


def test_minimal_runs_and_a_rerun_is_all_hits(tmp_path):
    stub = tmp_path / "stub" / "transformers"
    stub.mkdir(parents=True)
    (stub / "__init__.py").write_text(
        textwrap.dedent("""
            def pipeline(task, model):
                return lambda texts: [{"score": len(t) / 100} for t in texts]
        """)
    )
    env = {"HOME": str(tmp_path / "home"), "PYTHONPATH": str(stub.parent), "PATH": "/usr/bin:/bin"}

    def run():
        return subprocess.run(
            [sys.executable, str(ROOT / "examples" / "minimal.py")],
            env=env,
            capture_output=True,
            text=True,
            timeout=120,
            cwd=tmp_path,
        )

    first = run()
    assert first.returncode == 0, first.stderr
    assert "Loved it" in first.stdout and "{'steps': 100}" in first.stdout
    second = run()
    assert second.returncode == 0, second.stderr
    p = fg.project("demo", store=str(tmp_path / "home" / ".fieldgraph" / "demo"))
    jobs = p.sql("SELECT id FROM fg.jobs ORDER BY submitted").to_pylist()
    assert len(jobs) == 2
    done = {r["op"]: r["done"] for r in p.job(jobs[1]["id"]).progress().to_pylist()}
    assert all(n == 0 for n in done.values()), done


def test_minimal_without_transformers_fails_naming_the_op(tmp_path):
    missing = tmp_path / "stub" / "transformers"
    missing.mkdir(parents=True)
    (missing / "__init__.py").write_text("raise ModuleNotFoundError(\"No module named 'transformers'\")\n")
    env = {"HOME": str(tmp_path / "home"), "PYTHONPATH": str(missing.parent), "PATH": "/usr/bin:/bin"}
    subprocess.run(
        [sys.executable, str(ROOT / "examples" / "minimal.py")],
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
        cwd=tmp_path,
    )
    p = fg.project("demo", store=str(tmp_path / "home" / ".fieldgraph" / "demo"))
    [row] = p.sql("SELECT id FROM fg.jobs").to_pylist()
    job = p.job(row["id"])
    assert job.status == "failed", job._error
    assert "every row of Sentiment (3 rows) failed" in job._error, job._error
    [err] = p.sql("SELECT DISTINCT op, message FROM fg.errors").to_pylist()
    assert err["op"] == "Sentiment" and "transformers" in err["message"], err


def toy_helpers(np, Checkpoint, defined, root):
    """`defined` receives rl.py's own classes (Episode) once it has run; frames go to `root`."""
    from library.types import Model

    def make_env(env, seed):
        return {"env": env, "seed": seed, "dir": str(root)}

    def run_episode(game, policy, id, player, policy_step):
        time.sleep(0.05)  # an environment step takes time; in test mode players share one GIL
        frames = pathlib.Path(game["dir"]) / f"{id}.npy"
        np.save(frames, np.full(4, game["seed"], dtype=np.float32))
        return defined["Episode"](id, player, policy_step, frames, [0, 1], [[0.5, 0.5]] * 2, [1.0, 0.0])

    def load_policy(ckpt):
        return ckpt

    def load_value_model(name):
        return name

    def vtrace(critic, obs, rewards, logits):
        return {"value": float(np.sum(obs)) + sum(rewards)}

    def transitions(row):
        return [{"adv": row["adv"]["value"], "step": row["policy_step"]}] * 64

    def load_learner(initial, learning_rate):
        return {"lr": learning_rate}, None, 1_000_000 - 300  # the last 300 steps

    def update(net, opt, batch):
        return 1.0 / (1 + len(batch))

    def save_checkpoint(net, opt, step):
        return Checkpoint(Model("toy", f"policy-{step}"), None, step)

    return {k: v for k, v in locals().items() if callable(v) and k[0].islower() and k not in ("np",)}


def test_rl_example_runs_its_feedback_loop(tmp_path, monkeypatch):
    import numpy as np

    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.chdir(tmp_path)
    monkeypatch.syspath_prepend(str(ROOT / "examples" / "speech"))
    from library.types import Checkpoint

    defined = {}
    helpers = toy_helpers(np, Checkpoint, defined, tmp_path)
    source = (ROOT / "examples" / "speech" / "rl.py").read_text()
    module = runpy._run_module_code(  # noqa: SLF001 - runs rl.py's own code with the helpers it leaves out
        compile(source, str(ROOT / "examples" / "speech" / "rl.py"), "exec"),
        init_globals=helpers,
        mod_name="rl_example",
    )
    defined["Episode"] = module["Episode"]
    p, run = module["p"], module["run"]
    job = p.run(run).wait(60)
    assert job.status == "succeeded", job._error
    assert p.get(run.result).step == 1_000_000
    steps = p.sql("SELECT policy_step, count(*) AS episodes FROM episodes GROUP BY 1 ORDER BY 1").to_pylist()
    assert len(steps) > 1, "players picked up the checkpoints the trainer yielded"
    assert p.sql("SELECT count(*) AS n FROM metrics").to_pylist()[0]["n"] == 300


@pytest.mark.parametrize("mode", [{"tm": "test", "lc": "cluster"}[m] for m in MODES])
def test_the_tour_checks_every_feature(tmp_path, mode):
    env = {**os.environ, "HOME": str(tmp_path / "home"), "FG_BIN": str(FG)}
    out = subprocess.run(
        [sys.executable, str(ROOT / "examples" / "tour" / "tour.py"), mode],
        env=env,
        capture_output=True,
        text=True,
        timeout=900,
        cwd=tmp_path,
    )
    assert out.returncode == 0, out.stdout[-4000:] + out.stderr[-4000:]
    assert f"({mode} mode)" in out.stdout.splitlines()[-1]
    assert out.stdout.count("From `") >= 3, "fg diagram after the first section and twice at the end"
    assert max(len(line) for line in out.stdout.splitlines()) <= 120, "diagrams fit 120 columns"


def test_actor_example_trains_on_after_a_killed_client(tmp_path, monkeypatch):
    """examples/actor: step-API training on a `count=4` actor over 2 nodes; a killed client
    reruns the script and trains on from its first new step (design 9, "Actors")."""
    from conftest import Cluster, wait_for

    here = ROOT / "examples" / "actor"
    train = [sys.executable, str(here / "train.py"), "--steps", "40"]
    ref = subprocess.run([*train, "--store", str(tmp_path / "ref")], cwd=here, capture_output=True, text=True)
    assert ref.returncode == 0, ref.stderr
    c = Cluster(tmp_path / "cluster")
    try:
        for h in ("h1", "h2"):
            c.node(h, args=("--memory", "10GB"))
        env = {**os.environ, "FG_CA": c.ca}
        cmd = [*train, "--cluster", c.address, "--count", "4"]
        first = subprocess.Popen(
            cmd, cwd=here, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True
        )
        monkeypatch.setenv("FG_CA", c.ca)
        p = fg.project("lora", cluster=c.address)

        def steps():
            try:
                return p.sql("SELECT count(*) AS n FROM lora WHERE method = 'optim_step'").to_pylist()[0]["n"]
            except Exception:  # noqa: BLE001 - no commit yet
                return 0

        wait_for(lambda: steps() >= 15, 300, "15 committed steps")
        first.kill()
        first.wait()
        again = subprocess.run(cmd, cwd=here, env=env, capture_output=True, text=True, timeout=600)
        assert again.returncode == 0, again.stdout + again.stderr
        hosts = p.sql("SELECT DISTINCT host FROM fg.workers WHERE name = 'lora'").to_pylist()
        assert len(hosts) == 2

        def losses(q):
            return [
                r["loss"]
                for r in q.sql(
                    "SELECT reply.value AS loss FROM lora WHERE method = 'forward_backward' ORDER BY _pos"
                ).to_pylist()
            ]

        expected = losses(fg.project("lora", store=str(tmp_path / "ref")))
        assert losses(p) == pytest.approx(expected, rel=1e-4)
        assert len(expected) == 40
    finally:
        c.close()
