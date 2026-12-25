"""Isolated Git repository, server and one real Python worker."""

import json
import os
import selectors
import signal
import subprocess
import tempfile
import time
from contextlib import contextmanager, ExitStack, nullcontext
from pathlib import Path

HOME = Path.home()
ROOT = Path(__file__).resolve().parents[2]
TL = Path(os.environ.get("TL_BIN", ROOT / "target/debug/tl")).resolve()


def environment(home):
    env = {k: v for k, v in os.environ.items() if not k.startswith(("TL_", "AWS_", "GIT_"))}
    for var, suffix in (("UV_CACHE_DIR", ".cache/uv"), ("UV_PYTHON_INSTALL_DIR", ".local/share/uv/python")):
        env.setdefault(var, str(HOME / suffix))
    home.mkdir(exist_ok=True)
    return dict(env, HOME=str(home), XDG_CONFIG_HOME=str(home / ".config"), NO_PROXY="127.0.0.1,localhost")


def stop(proc):
    if proc.poll() is not None:
        return
    os.killpg(proc.pid, signal.SIGTERM)
    try:
        proc.wait(5)
    except subprocess.TimeoutExpired:
        os.killpg(proc.pid, signal.SIGKILL)
        proc.wait()


@contextmanager
def daemon(work, env, *args):
    with subprocess.Popen(
        ["setpriv", "--pdeathsig", "TERM", TL, *args], env=env, cwd=work, start_new_session=True, text=True,
        stdout=subprocess.PIPE if args[0] == "node" else subprocess.DEVNULL,
        stderr=subprocess.PIPE if args[0] == "server" else None,
    ) as proc:
        try:
            stream = proc.stdout or proc.stderr
            with selectors.DefaultSelector() as selector:
                selector.register(stream, selectors.EVENT_READ)
                if not selector.select(20):
                    raise TimeoutError(f"{args[0]} startup")
                line = stream.readline().strip()
            if not line:
                raise RuntimeError(f"{args[0]} exited during startup")
            yield proc, line
        finally:
            stop(proc)


@contextmanager
def project(endpoint, bucket, pipeline, ops, *, trace=False, nodes=None, state=None, diagnostics=None, output=None, persistent=None, prepare=None, tls=None):
    workspace = nullcontext(persistent) if persistent else tempfile.TemporaryDirectory(prefix="tl-speed-")
    with workspace as directory, ExitStack() as stack:
        tmp = Path(directory)
        repo = tmp / "repo"
        fresh = not repo.exists()
        repo.mkdir(parents=True,exist_ok=True)
        env = environment(tmp / "home")
        if output:
            env["BENCH_OUTPUT"] = str(output)

        def command(*args, stdin=None, timeout=180):
            result = subprocess.run(args, cwd=repo, env=env, capture_output=True, text=True, input=stdin, timeout=timeout)
            if result.returncode:
                raise RuntimeError(f"{args} failed: {result.stderr} {result.stdout}")
            return result.stdout

        def tl(*args):
            return json.loads(command(TL, "--json", *args))

        if fresh:
            tl("init")
            if '"ops/bench.py"' in pipeline:
                (repo / "ops").mkdir(exist_ok=True)
                (repo / "ops/bench.py").write_text(ops)
            else:
                (repo / "ops.py").write_text(ops)
            (repo / "pipeline.tlane").write_text(pipeline)
            if prepare:
                prepare(repo,env)
            tl("check", "--codegen")
            command("git", "add", ".")
            command("git", "-c", "user.name=Speed", "-c", "user.email=speed@example.test", "commit", "-qm", "test")
        hosted = endpoint is not None or nodes is not None

        def cli(*args, branch, stdin=None, timeout=180, many=False):
            store = ("--store", "origin:example") if hosted else ()
            raw = command(TL, "--json", *args, *store, "--branch", branch, stdin=stdin, timeout=timeout)
            if many:
                return [json.loads(row) for row in raw.splitlines()]
            return json.loads(raw)

        cli.repo = repo
        cli.env = env
        if not hosted:
            (repo / ".tensorlane").mkdir(exist_ok=True)
            cli.trace = tmp / "frames.log"
            prefix = ["strace", "-f", "-o", cli.trace, "-e", "trace=sendmsg,sendto", "-s", "5", "-xx"] if trace else []
            proc = subprocess.Popen(["setpriv", "--pdeathsig","TERM", *prefix, TL, "host", ".tensorlane"], env=env, cwd=repo,
                                    start_new_session=True, stdout=subprocess.DEVNULL, stderr=diagnostics)
            stack.callback(stop, proc)
            deadline = time.monotonic() + 10
            while not (repo / ".tensorlane/host.sock").is_socket():
                if proc.poll() is not None or time.monotonic() > deadline:
                    raise RuntimeError("local host failed to start")
                time.sleep(0.01)
            yield cli
            return
        config = tmp / "server.toml"
        security = ""
        if tls:
            tls(tmp)
            env["TL_CA_FILE"] = str(tmp/"tls.pem")
            security = 'tls_cert="tls.pem"\ntls_key="key.pem"'
        bucket_config = ""
        if endpoint:
            bucket_config = f"""provider = "r2"
endpoint = "{endpoint}"
bucket = "{bucket}"
"""
        config.write_text(f"""root = "{state or 'state'}"
token = "owner"
{security}
[project.example]
{bucket_config}
[worker.production]
labels = ["cpu"]
""")
        owner = dict(env, AWS_ACCESS_KEY_ID="fixture", AWS_SECRET_ACCESS_KEY="fixture")
        def start_server(**options):
            launch = daemon(tmp, {**owner, **options}, "server", "--config", config, "--listen", "127.0.0.1:0")
            proc, line = stack.enter_context(launch)
            if "listening at" not in line:
                raise RuntimeError(line)
            env["TL_SERVER"] = line.split()[-1]
            env["TL_AUTH_TOKEN"] = "owner"
            return proc

        cli.start_server = start_server
        cli.server = start_server()
        cli.nodes = []
        cli.address = env["TL_SERVER"]
        def add_node(address=None, **extra):
            i = len(cli.nodes)
            fields = [flag for key in extra for flag in ("--allow-env", key)]
            ticket = tl("auth", "token", "create", "node", "--preset", "worker", *fields)
            path = tmp / f"token-{i}"
            path.write_text(ticket["token"])
            path.chmod(0o600)
            worker = dict(environment(tmp / f"node-{i}"), TL_SERVER=address or cli.address, **extra)
            proc, line = stack.enter_context(daemon(tmp, worker, "node", "--json", "--join-token-file", path))
            assert json.loads(line)["workers"] == 1, line
            cli.nodes.append(proc)
            return proc
        cli.add_node = add_node
        for _ in range(1 if nodes is None else nodes):
            add_node()
        yield cli
