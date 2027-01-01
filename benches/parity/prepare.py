"""Builds what a timed run needs: the stub, and a worker venv holding the release native module.

`uv run --script benches/parity/prepare.py` after `cargo build --release -p tl -p rs-worker` and
a release build of crates/worker/tl-python. The venv is separate from the integration venv so timing
never uses a debug extension."""

import shutil
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
import stub  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]
VENV = ROOT / "target/parity/venv"
RUNNER = ROOT / "target/parity/runner"
NATIVE = ROOT / "crates/worker/tl-python/target/release/libtensorlane_native.so"
WORKER_PACKAGES = ["pyarrow==26.0.1", "numpy==2.5.5"]
# The baseline tournament's clients; pinned so a report names exactly what it raced.
RUNNER_PACKAGES = WORKER_PACKAGES + ["boto3==1.45.5", "awscrt==0.38.3", "obstore==0.12.1"]


def venv() -> Path:
    python = VENV / "bin/python"
    if not python.exists():
        subprocess.run(["uv", "venv", "-q", "--python", "3.13", str(VENV)], check=True)
    subprocess.run(["uv", "pip", "install", "-q", "--python", str(python), *WORKER_PACKAGES], check=True)
    site = Path(subprocess.check_output([str(python), "-c", "import sysconfig;print(sysconfig.get_paths()['purelib'])"], text=True).strip())
    package = site / "tensorlane"
    package.mkdir(exist_ok=True)
    for source in (ROOT / "sdks/python/tensorlane").glob("*.py"):
        shutil.copy2(source, package / source.name)
    shutil.copy2(NATIVE, site / "tensorlane_native.so")
    subprocess.run([str(python), "-IB", "-c", "import tensorlane, tensorlane_native, pyarrow, numpy"], check=True)
    return python


def runner() -> Path:
    python = RUNNER / "bin/python"
    if not python.exists():
        subprocess.run(["uv", "venv", "-q", "--python", "3.13", str(RUNNER)], check=True)
    subprocess.run(["uv", "pip", "install", "-q", "--python", str(python), *RUNNER_PACKAGES], check=True)
    subprocess.run([str(python), "-IB", "-c", "import boto3, awscrt, obstore, pyarrow, numpy"], check=True)
    return python


LOCK = ROOT / "target/parity/lock"
PYPROJECT = ('[project]\nname = "parity"\nversion = "0.1.0"\nrequires-python = ">=3.13"\n'
             f'dependencies = [{", ".join(repr(p).replace(chr(39), chr(34)) for p in WORKER_PACKAGES)}]\n')


def lock() -> Path:
    """The benchmark projects' pyproject.toml and uv.lock; the lab namespace has no network."""
    LOCK.mkdir(parents=True, exist_ok=True)
    (LOCK / "pyproject.toml").write_text(PYPROJECT)
    subprocess.run(["uv", "lock", "-q", "--python", "3.13"], cwd=LOCK, check=True)
    return LOCK


def main() -> None:
    missing = [p for p in (ROOT / "target/release/tl", NATIVE) if not p.exists()]
    if missing:
        sys.exit(f"build first: missing {', '.join(map(str, missing))}")
    stub.build()
    print("worker python:", venv())
    print("runner python:", runner())
    print("project lock:", lock())


if __name__ == "__main__":
    main()
