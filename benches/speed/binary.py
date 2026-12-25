"""The original incompressible binary input via Tensorlane's public NDJSON API."""

import base64
import json
from types import SimpleNamespace

import pyarrow as pa

PIPE = """type Record {
    key id: str
    b: bytes
}
external inputs: Record
"""
TABLE = "pipeline.tlane:inputs"


class Binary:
    def __init__(self, cli):
        self.cli = cli

    def replace(self, table, rows):
        lines = (json.dumps(dict(id=str(r["id"]), b=base64.b64encode(r["b"]).decode())) for r in rows)
        result = self.cli("edit", TABLE, "append", branch=table, stdin="\n".join(lines))
        assert result["rows"] == len(rows) and result["commit"]

    def sql(self, query):
        query = query.replace("FROM t", f'FROM "{TABLE}"')
        # Preserve numeric insertion order of k0..k255 without a physical _pos.
        query = query.replace("ORDER BY _pos", "ORDER BY CAST(substr(id, 2) AS BIGINT)")

        def read():
            rows = self.cli("sql", query, branch="t", many=True)
            column = "m" if "max(" in query else "b"
            assert len(rows) == (1 if column == "m" else 256)
            return pa.table({column: [base64.b64decode(r[column]) for r in rows]})

        return SimpleNamespace(to_arrow=read)
