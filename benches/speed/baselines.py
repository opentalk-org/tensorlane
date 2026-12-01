"""The plain scripts of docs/requests.md's `plain` column: boto3 and pyarrow against the same S3
server and proxy, state in a local sqlite3 database, footers and indexes cached in process.
Each function does a row's useful work once; `ROWS[row](plain)` runs it."""

import io
import sqlite3

import pyarrow as pa
import pyarrow.parquet as pq


class Plain:
    """One script's bucket, its sqlite3 index (`_id` → file) and its in-process cache."""

    def __init__(self, s3, bucket: str, path: str):
        self.s3, self.bucket, self.db, self.n = s3, bucket, sqlite3.connect(path), 0
        self.db.executescript(
            "CREATE TABLE IF NOT EXISTS ids (id TEXT PRIMARY KEY, file TEXT);"
            "CREATE TABLE IF NOT EXISTS cache (key TEXT PRIMARY KEY, file TEXT);"
        )
        self.put("t", pa.table({"id": [f"k{i}" for i in range(100)], "x": list(range(100))}))

    def put(self, name: str, t: pa.Table) -> str:
        self.n += 1
        key, buf = f"{name}/{self.n}.parquet", io.BytesIO()
        pq.write_table(t, buf)
        self.s3.put_object(Bucket=self.bucket, Key=key, Body=buf.getvalue())
        with self.db:  # the `_id` index of input tables
            ids = [(i, key) for i in t["id"].to_pylist()] if name != "y" else []
            self.db.executemany("INSERT OR REPLACE INTO ids VALUES (?, ?)", ids)
        return key

    def get(self, key: str) -> pa.Table:
        return pq.read_table(io.BytesIO(self.s3.get_object(Bucket=self.bucket, Key=key)["Body"].read()))

    def file(self, id_: str) -> str:
        return self.db.execute("SELECT file FROM ids WHERE id = ?", (id_,)).fetchone()[0]

    def run(self, f) -> None:
        """Reads `t`, applies `f` to rows not in the cache table, writes the outputs."""
        key = self.file("k0")
        if self.db.execute("SELECT 1 FROM cache WHERE key = ?", (key,)).fetchone():
            return
        t = self.get(key)
        out = self.put("y", pa.table({"id": t["id"], "y": [f(x) for x in t["x"].to_pylist()]}))
        with self.db:
            self.db.execute("INSERT INTO cache VALUES (?, ?)", (key, out))

    def update(self) -> None:
        t = self.get(self.file("k5"))
        self.put("t", t.set_column(1, "x", pa.array([x + 1 for x in t["x"].to_pylist()])))

    def delete(self) -> None:
        with self.db:
            self.db.execute("DELETE FROM ids WHERE id = 'k99'")


ROWS = {
    "table.create": lambda p: p.put("u", pa.table({"id": ["a"], "x": [1]})),
    "edit.append": lambda p: p.put("t", pa.table({"id": [f"a{p.n}"], "x": [1]})),
    "edit.update": Plain.update,
    "edit.delete": Plain.delete,
    "table.sync": lambda p: p.put("t", pa.table({"id": [f"s{p.n}"], "x": [p.n]})),
    "run.cold": lambda p: (p.db.execute("DELETE FROM cache"), p.run(lambda x: x + 1)),
    "run.warm": lambda p: p.run(lambda x: x + 1),
    "run.chain": lambda p: (p.db.execute("DELETE FROM cache"), p.run(lambda x: (x + 1) * 2)),
    "sql.small": lambda p: p.get(p.file("k0")),
    "sql.id": lambda p: p.get(p.file("k5")),
    "get": lambda p: p.get(p.file("k0")),
}
