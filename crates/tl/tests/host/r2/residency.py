"""Disk residency preserves values and can avoid provider reads across a restart."""
from wire import count


def cached(store, prefix=""):
    """Admitted bodies of the store's residency index, blob ranges named `blob-*`.
    Every matching entry, interest records included, must have its body."""
    index, = (d for d in store.rglob("residency") if d.is_dir())
    bodies = sorted(index.glob(f"{prefix}*.body"))
    assert len(list(index.glob(f"{prefix}*.use"))) == len(bodies)
    return bodies


def residency(wire, project, values):
    for first, visits in (("auto", [1, 1, 0]), ("disk", [1, 0])):
        with project(wire, retain=True) as p:
            phases = [(first, n, False) for n in visits] + [("disk", 1, True), ("disk", 0, False)]
            with (p.checkout / "leaf.py").open("a") as python, (p.checkout / "flow.tlane").open("a") as flow:
                for i, (mode, _, _) in enumerate(phases, 1):
                    python.write(f"\ndef inc{i}(n: int) -> int:\n    return n + {i}\n")
                    flow.write(f'from "leaf.py" import inc{i}\nlet plus{i} = inc{i}(input.value)\n')
                    flow.write(f'tune plus{i} {{ persist = "{mode}" }}\n')
            p.bare("check tuned reads", "check", "--update-lock", "--codegen")
            p.seed()
            for i, (mode, expected, corrupt) in enumerate(phases, 1):
                p.stop()
                if corrupt:
                    # Corrupt only the disposable copy. Checksum validation must
                    # reject it and the disk pass must repair it from the provider.
                    body, = cached(p.store)
                    body.write_bytes(bytes(body.stat().st_size))
                table = f"flow.tlane:plus{i}"
                requests, run = p.cli(f"{mode} pass {i}", "run", table)
                p.succeeded(run)
                count(requests, get=expected, put=1)
                requests, rows = p.cli("inspect", "sql", f'select value from "{table}" order by _pos')
                count(requests, get=1)
                assert rows == [{"value": v + i} for v in values]
    with project(wire, retain=True) as p:
        (p.checkout / "seeks.py").write_text("""
from pathlib import Path
import os

def sample() -> Path:
    path = Path(os.environ["TMPDIR"]) / "payload"
    path.write_bytes(b"f" * (10 << 20))
    return path

def seek(path: Path, n: int) -> int:
    with path.open("rb", buffering=0) as f:
        f.seek((2 << 20) + n)
        assert f.read(9) == b"f" * 9
    return n
""")
        (p.checkout / "seeks.tlane").write_text(
            'from "seeks.py" import sample, seek\ndisk let source = sample()\n' +
            "".join(f'let seek{i} = seek(source.value, {i})\n' for i in range(3))
        )
        p.bare("check seeks", "check", "--update-lock", "--codegen")
        _, run = p.cli("write standalone blob", "run", "seeks.tlane:source")
        p.succeeded(run)
        for i in range(3):
            p.stop()
            if i == 2:
                body, = cached(p.store, "blob-")
                body.write_bytes(bytes(body.stat().st_size))
            requests, run = p.cli("seek using range cache", "run", f"seeks.tlane:seek{i}")
            p.succeeded(run)
            reads = [r for r in requests if r["method"] == "GET" and "/blobs/" in r["path"]]
            assert len(reads) == int(i != 1)
            assert all(r["range"] == "bytes=2097152-2359295" for r in reads)
