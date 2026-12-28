"""Start with a published R2 catalog containing packed Path values."""
from copy import copy
import json
import os
from pathlib import Path
import subprocess
import tempfile


def offline(wire, project, binary):
    from hosted import joined
    with project(wire, retain=True) as src, tempfile.TemporaryDirectory() as temp:
        state = Path(temp) / "state"
        state.mkdir(mode=0o700)
        src.store = state / "stores/demo"
        src.store.parent.mkdir()
        (src.checkout / "blobs.tlane").write_text('from "paths.py" import files\nlet paths = files()\n')
        (src.checkout / "paths.py").write_text("""
from collections.abc import Iterator
from pathlib import Path
import os

def files() -> Iterator[Path]:
    for n in (0, 7, 80000, 80000, 68157441):
        path = Path(os.environ["TMPDIR"]) / str(n)
        path.write_bytes(b"z" * n)
        yield path
""")
        def parquet(last):
            subprocess.run(
                [os.environ["TL_WORKER_PYTHON"], "-I", "-B", "-c",
                 "import pyarrow as pa, pyarrow.parquet as pq;"
                 f"data = dict(raw=[b'x'*52,b'abc',b''],score=[2,3,{last}]);"
                 "pq.write_table(pa.table(data),'inline.parquet')"],
                check=True, cwd=src.checkout, timeout=10,
            )

        parquet(4)
        (src.checkout / "inline.tlane").write_text(
            'type Packet { raw: blob, score: int }\nlet items: Packet = parquet("inline.parquet")\n'
        )
        src.bare("check blobs", "check", "--update-lock", "--codegen")
        uploads, run = src.cli("publish blobs", "--branch", "exp/files", "run", "blobs.tlane:paths")
        src.succeeded(run)
        _, inline = src.cli("publish inline", "--branch", "exp/inline", "run", "inline.tlane:items")
        src.succeeded(inline)
        src.stop()
        # A local project records the Git runs in its checkout. Serve them from
        # the matching bare repository when reopening the catalog as hosted.
        repo = state / "repositories/demo"
        subprocess.run(["git", "init", "-q", "--bare", repo], check=True)
        subprocess.run(["git", "-C", repo, "fetch", "-q", src.checkout, "refs/tl/*:refs/tl/*"], check=True)
        disk = copy(src)
        disk.params = {}
        disk.store = Path(temp) / "offline"
        try:
            with joined(Path(temp), str(binary), src) as (client, _, url, *_):
                pull = "--store", disk.store, "--json", "pull", "default:demo", "exp/files"
                one = client("auth", "--name", "default", "token", "create", "one", "--allow", "read=blobs.tlane:paths")
                client("auth", "--name", "one", "login", url, "--token-file", "-", stdin=one)
                denied = client(*pull[:-2], "one:demo", "exp/files", fail=True)
                assert b"does not allow" in denied, denied
                assert not wire.cut("no export authority")
                key = next(r["path"] for r in uploads if "/blobs/packs/" in r["path"] and int(r["sent"] or 0) > 0)
                ref = dict(Bucket=src.bucket, Key=key.removeprefix("/" + src.bucket + "/"))
                original = wire.client.get_object(**ref)["Body"].read()
                wire.client.put_object(**ref, Body=b"changed generation")
                wire.cut("replace a packed blob")
                failure = client(*pull, fail=True)
                wire.verify_safe(failure)
                rejected = wire.cut("wrong generation blocks the entire pull")
                assert any(r["status"] == 412 and r["match"] for r in rejected)
                wire.client.put_object(**ref, Body=original)
                wire.cut("restore original pack")
                first = json.loads(client(*pull))
                reads = wire.cut("descriptor column, two small blobs and five pinned ranges")
                assert len(reads) == 8 and all(r["match"] and r["range"] and r["query"] for r in reads)
                assert first == json.loads(client(*pull))
                assert not wire.cut("repeated blob pull")
                slice_sql = 'SELECT value FROM "blobs.tlane:paths" WHERE _pos >= 3'
                sliced = json.loads(client(*pull, "--slice", slice_sql))
                read, = wire.cut("slice reuses authorized destination blobs")
                assert read["match"] and read["range"]
                inline_pull = *pull[:-1], "exp/inline"
                old = json.loads(client(*inline_pull))
                reads = wire.cut("one inline column and one integer column")  # adjacent: one window
                assert len(reads) == 1 and all(r["match"] and r["range"] for r in reads)
                parquet(9)
                src.bare("recheck table", "check", "--update-lock", "--codegen")
                command = "--store", "default:demo", "--branch", "exp/inline", "run", "inline.tlane:items"
                assert json.loads(client(*command, "--json"))["status"] == "succeeded"
                assert [r["method"] for r in wire.cut("change one column")] == ["PUT", "HEAD"]
                assert json.loads(client(*inline_pull)) != old
                read, = wire.cut("incremental pull reads only the changed column")
                assert read["range"] and read["match"]
                disk.stop()
            query = 'SELECT count(value) AS n FROM "default:demo/exp/files"."blobs.tlane:paths"'
            assert disk.bare("offline SQL", "sql", query) == [{"n": 5}]
            query = query.replace("default:demo/exp/files", sliced["commit"])
            assert disk.bare("offline slice", "sql", query) == [{"n": 2}]
            query = 'SELECT count(raw) AS n, sum(score) AS total FROM "default:demo/exp/inline"."inline.tlane:items"'
            assert disk.bare("offline inline blob", "sql", query) == [{"n": 3, "total":14}]
            files = [p for p in (disk.store / "objects").rglob("*") if p.is_file()]
            packs = [p for p in files if "user.tl_key" in os.listxattr(p)
                     and b"/blobs/" in os.getxattr(p, "user.tl_key")]
            assert sum(p.stat().st_size for p in packs) == 80007 + 68157441
            for pack in packs:
                with pack.open("rb") as file:
                    while data := file.read(65536):
                        assert data == b"z" * len(data)
        finally:
            disk.stop(required=False)
            disk.verify_files()
