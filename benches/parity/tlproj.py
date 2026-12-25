"""A Tensorlane project driven through the built `tl` launcher, with R2 storage on the stub.

Each project has its own checkout, store and HOME. Credentials are fixed test values passed in
the environment only; the stub does not verify signatures, but `tl` still signs every request."""

import json
import os
import select
import signal
import socket
import struct
import subprocess
import time
from pathlib import Path

import measure
import stub as stubmod

ROOT = Path(__file__).resolve().parents[2]
BUILD = os.environ.get("TL_PARITY_BUILD", "release")
TL = Path(os.environ.get("TL_BIN", ROOT / "target" / BUILD / "tl"))
WORKER_PYTHON = Path(os.environ.get("TL_WORKER_PYTHON", ROOT / "target/parity/venv/bin/python"))


class RunFailed(RuntimeError):
    pass


class Project:
    def __init__(self, root: Path, stub: stubmod.Stub, bucket: str, cores: str, store: str | None = None):
        self.root = root
        self.checkout = root / "checkout"
        self.store = store or str(root / "store")
        self.home = root / "home"
        self.cores = cores
        self.stub = stub
        self.home.mkdir(parents=True, exist_ok=True)
        self.checkout.mkdir(parents=True, exist_ok=True)
        subprocess.run(["git", "init", "-q", str(self.checkout)], check=True)
        self.env = dict(
            PATH=os.environ["PATH"],
            HOME=str(self.home),
            TMPDIR=str(self.home),
            TL_WORKER_PYTHON=str(WORKER_PYTHON),
            GIT_CONFIG_NOSYSTEM="1",
            AWS_EC2_METADATA_DISABLED="true",
            NO_PROXY="*",
            TL_R2_ENDPOINT=stub.endpoint,
            TL_R2_BUCKET=bucket,
            TL_R2_ACCESS_KEY_ID=stubmod.ACCESS,
            TL_R2_SECRET_ACCESS_KEY=stubmod.SECRET,
        )
        # The lab has no network: worker environments come from the uv cache prepare.py filled.
        self.env["UV_CACHE_DIR"] = os.environ.get("UV_CACHE_DIR", str(Path.home() / ".cache/uv"))
        self.env["UV_OFFLINE"] = "true"
        # Rust workers build offline from the user's toolchain and registry cache.
        self.env["CARGO_HOME"] = os.environ.get("CARGO_HOME", str(Path.home() / ".cargo"))
        self.env["RUSTUP_HOME"] = os.environ.get("RUSTUP_HOME", str(Path.home() / ".rustup"))
        self.env["CARGO_NET_OFFLINE"] = "true"
        self.env["TL_INPUT_ORIGINS"] = stub.endpoint
        # Secrets need a wrapping key outside checkout and store (docs/cli.md "Administration").
        kek = self.home / "kek"
        kek.write_bytes(os.urandom(32))
        kek.chmod(0o600)
        self.env["TL_KEK_FILE"] = str(kek)
        self.cli("init")

    def write(self, files: dict[str, str]) -> None:
        for name, text in files.items():
            path = self.checkout / name
            path.parent.mkdir(parents=True, exist_ok=True)
            # `{stub}` is the stub's origin: external-input and crawler points read from it.
            # `{scratch}` is a project-private directory that survives worker calls (call TMPDIRs do not).
            path.write_text(text.replace("{stub}", self.stub.endpoint).replace("{scratch}", str(self.home)))

    def dependencies(self) -> None:
        """Declares third-party worker imports the way user projects do: pyproject + uv.lock,
        prepared outside the lab (prepare.py) because the lab has no network."""
        lock = ROOT / "target/parity/lock"
        for name in ("pyproject.toml", "uv.lock"):
            self.write({name: (lock / name).read_text()})

    def check(self) -> None:
        self.cli("check", "--update-lock", "--codegen", timeout=600)

    def cli(self, *args: str, timeout: float = 3600, stdin: str | None = None, store: bool = False):
        """Runs `tl --json [--store S] args`; returns (parsed stdout, wall seconds)."""
        command = ["taskset", "-c", self.cores, str(TL), "--json", *(["--store", self.store] if store else []), *args]
        start = time.perf_counter()
        proc = subprocess.run(command, cwd=self.checkout, env=self.env, input=stdin,
                              capture_output=True, text=True, timeout=timeout)
        wall = time.perf_counter() - start
        if proc.returncode:
            raise RunFailed(f"tl {' '.join(args)} exited {proc.returncode}: {(proc.stderr + proc.stdout).strip()[-2000:]}")
        out = proc.stdout.strip()
        return (json.loads(out) if out else None), wall

    def run(self, target: str, timeout: float = 3600) -> tuple[dict, float]:
        try:
            result, wall = self.cli("run", target, timeout=timeout, store=True)
            if result.get("status") != "succeeded":
                raise RunFailed(f"run {target}: {result}")
        except RunFailed as failure:
            raise RunFailed(f"{failure}{self.failed_ops()}") from None
        return result, wall

    def failed_ops(self) -> str:
        """The per-operation causes behind a failed run (docs/cli.md: the `errors` table)."""
        try:
            rows, _ = self.sql("SELECT op, message FROM errors LIMIT 5", timeout=60)
        except (RunFailed, subprocess.TimeoutExpired) as e:
            return f" | errors table unavailable: {str(e)[:300]}"
        return "".join(f" | {r.get('op')}: {str(r.get('message'))[:600]}" for r in rows)

    def sql(self, query: str, timeout: float = 3600) -> tuple[list[dict], float]:
        return self.cli("sql", query, timeout=timeout, store=True)

    def host_pid(self) -> int | None:
        sock = Path(self.store) / "host.sock"
        if not sock.is_socket():
            return None
        with socket.socket(socket.AF_UNIX) as link:
            try:
                link.connect(str(sock))
            except (ConnectionRefusedError, FileNotFoundError):
                return None
            pid, uid, _ = struct.unpack("3i", link.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, 12))
        exe = Path(f"/proc/{pid}/exe")
        if uid != os.getuid() or not exe.exists() or not exe.samefile(TL):
            raise RuntimeError("unrecognized store owner")
        return pid

    def stop(self) -> None:
        """Kills this project's detached host, pinned by pidfd."""
        pid = self.host_pid()
        if pid is None:
            return
        fd = os.pidfd_open(pid)
        try:
            signal.pidfd_send_signal(fd, signal.SIGKILL)
            select.select([fd], [], [], 10)
        finally:
            os.close(fd)

    def local_state(self) -> dict:
        """Local bytes beside object storage: the catalog and the disposable residency cache."""
        return {"catalog_bytes": measure.du(self.root / "store"),
                "cache_bytes": measure.du(self.home / ".cache" / "tensorlane")}

    def close(self) -> None:
        self.stop()

    @property
    def ports(self) -> list[int]:
        """Ports besides the stub's that the lab shapes (none: the local host is a Unix socket)."""
        return []

    def clear_residency(self) -> None:
        """Drops disposable local payload copies (store/objects) with the host stopped, so a
        cold trial reads its inputs from object storage."""
        self.stop()
        objects = Path(self.store) / "objects"
        if objects.is_dir():
            for path in sorted(objects.rglob("*"), reverse=True):
                if path.is_dir() and not path.is_symlink():
                    path.rmdir()
                else:
                    path.unlink()
