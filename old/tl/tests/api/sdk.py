"""The calls of each SDK, against the server the other tests of this folder use."""
import json
import os
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[4]


def every(checkout, check, publish, **options):
    show = "import('./tests/calls.js').then(({FLOW, OPS}) => console.log(JSON.stringify([FLOW, OPS])))"
    flow, ops = json.loads(subprocess.check_output(["node", "-e", show], cwd=ROOT / "js"))
    files = {"sdk.tlane": flow, "sdk_calls.py": ops}
    for name, text in files.items():
        (checkout / name).write_text(text)
    check("check", "--update-lock", "--codegen")
    python = os.environ.get("TL_WORKER_PYTHON", "python3")
    calls = [python, "py/tests/sdk/calls.py"]
    example = ["--quiet", "--offline", "-p", "tl-client", "--example", "calls"]
    cargo = os.environ.get("CARGO", "cargo")
    subprocess.run([cargo, "build", *example], cwd=ROOT, check=True)
    commands = {
        "exp/rust": [cargo, "run", *example, "--"],
        "exp/js": ["node", "js/tests/node.js"],
        "exp/py": [*calls, "blocking"],
        "exp/async": [*calls, "asyncio"],
        # Last: a window remembers its closed tab for a moment.
        "exp/page": ["node", "ui/tests/calls.js"],
    }
    for branch, command in commands.items():
        # Code of its own, so that no client reuses what another computed.
        publish(files | {"sdk_calls.py": ops.replace("doubling", f"doubling for {branch}")}, branch, "sdk.tlane:sent")
        given = json.dumps(options | {"branch": branch})
        done = subprocess.run([*command, given], cwd=ROOT, env=os.environ, capture_output=True, text=True, timeout=180)
        assert done.returncode == 0, done.stdout + done.stderr
    if window := options.get("window"):
        given = json.dumps({"window": window, "project": options["project"], "branch": "exp/py"})
        script = Path(__file__).with_name("latency.py")
        done = subprocess.run([python, script, given], capture_output=True, text=True, timeout=120)
        assert done.returncode == 0, done.stdout + done.stderr
