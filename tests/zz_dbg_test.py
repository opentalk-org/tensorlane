import time
import uuid

from programs import go
from test_faults import COLUMNS, Faulty

import fieldgraph as fg


def test_dbg(s3, monkeypatch):
    monkeypatch.setenv("FG_COMMIT_INTERVAL_MS", "200")
    store = s3.bucket("dbg") + "/root"
    f = Faulty(s3)
    for how, at in [("none", -1), ("503", 3), ("outage", 5), ("stall", 2)]:
        t0 = time.monotonic()
        q = fg.project("p" + uuid.uuid4().hex[:6], store=f"{store}/{uuid.uuid4().hex[:6]}")
        f.log, f.at, f.how, f.down = [], at, how, False
        try:
            go(q, COLUMNS, wait=20)
            st = "ok"
        except AssertionError as e:
            st = str(e)[:200]
        print(how, at, len(f.log), round(time.monotonic() - t0, 1), st, flush=True)
        f.log, f.down = None, False
