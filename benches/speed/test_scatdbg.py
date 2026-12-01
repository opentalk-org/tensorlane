import time
import uuid

import pytest
from _kit import client, s3, s3_env  # noqa: F401
from test_ops_overhead import cluster, restore
from test_rtt import rows

pytestmark = pytest.mark.speed


class Timed(list):
    def append(self, x):
        super().append(f"{time.monotonic():.3f} {x}")


def test_dbg(s3, monkeypatch, tmp_path):  # noqa: F811
    s3_env(monkeypatch, s3, tmp_path)
    client(s3).create_bucket(Bucket=(bucket := uuid.uuid4().hex[:12]))
    c = cluster(tmp_path, monkeypatch, store=f"s3://{bucket}/p")
    try:
        c.project().table("t", rows(0))
        restore(c, tmp_path)
        s3.delay = 0.1
        s3.log = Timed()
        t0 = time.monotonic()
        print("SECS", restore(c, tmp_path))
        for line in s3.log:
            ts, rest = line.split(" ", 1)
            print("REQ", f"{float(ts) - t0:6.2f}", rest)
    finally:
        c.close()
    assert False
