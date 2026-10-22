"""The examples run as written in test mode: examples/minimal.py with a stand-in for
`transformers`, and examples/speech/rl.py with toy versions of the helpers it leaves to the
user (its fieldgraph calls unchanged)."""

import pathlib
import runpy
import subprocess
import sys
import textwrap
import time

import fieldgraph as fg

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


def test_shop_runs_and_an_edit_recomputes_only_its_rows(tmp_path):
    env = {"HOME": str(tmp_path / "home"), "PATH": "/usr/bin:/bin"}
    out = subprocess.run(
        [sys.executable, str(ROOT / "examples" / "shop.py")],
        env=env,
        capture_output=True,
        text=True,
        timeout=300,
        cwd=tmp_path,
    )
    assert out.returncode == 0, out.stderr
    assert "coupon  9" in out.stdout, "the bad coupons are in fg.errors"
    import ast

    def progress_after(label):
        line = next(ln for ln in out.stdout.splitlines() if ln.startswith(label))
        return ast.literal_eval(line[line.index("{") :])

    rerun, edit = progress_after("rerun:"), progress_after("after an edit:")
    assert all(rerun[op][0] == 0 for op in ("Sentiment", "language", "fit", "predict", "facts")), rerun
    assert edit["language"] == (2, 39), "one edited and one new review recompute"
