"""Commit logs and object-store PUTs per node (checklist C-SCALE-004/005): a 1→1 op over N rows
at 30 ms per row on 3 local node runtimes with the default commit interval, the store on moto
S3 behind one counting HTTP proxy per node and one for the coordinator. Reports, per node, the
commit logs it wrote, its non-blob PUTs per second and what they wrote, and when each log went
out; then the coordinator's PUTs per second and what they wrote.

    uv run --project python python benches/commit_logs.py [rows, default 3600]
"""

import collections
import http.client
import http.server
import pathlib
import re
import sys
import tempfile
import textwrap
import threading
import time
import urllib.parse

ROOT = pathlib.Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "tests"))

from _common import hardware  # noqa: E402

import fieldgraph as fg  # noqa: E402
from conftest import Cluster  # noqa: E402

OPS = """
import time

def double(x: int) -> int:
    time.sleep(0.03)
    return 2 * x
"""


class Proxy:
    """Forwards HTTP to `upstream` and records (method, path, time) of every request."""

    def __init__(self, upstream: str):
        up = urllib.parse.urlsplit(upstream)
        seen = self.requests = []

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def forward(self):
                body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
                seen.append((self.command, urllib.parse.urlsplit(self.path).path, time.time()))
                conn = http.client.HTTPConnection(up.hostname, up.port, timeout=120)
                headers = {k: v for k, v in self.headers.items() if k.lower() != "connection"}
                conn.request(self.command, self.path, body=body, headers=headers)
                r = conn.getresponse()
                data = r.read()
                self.send_response(r.status)
                for k, v in r.getheaders():
                    if k.lower() not in ("transfer-encoding", "connection", "content-length"):
                        self.send_header(k, v)
                length = r.getheader("Content-Length") if self.command == "HEAD" else None
                self.send_header("Content-Length", length or str(len(data)))
                self.end_headers()
                if self.command != "HEAD":
                    self.wfile.write(data)
                conn.close()

            do_GET = do_PUT = do_POST = do_HEAD = do_DELETE = forward

            def log_message(self, *a):
                pass

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()


def what(path: str) -> str:
    """The table or log directory a PUT writes, without the project prefix and file name."""
    parts = path.split("/")[3:]
    return re.sub(r"/[^/]*$", "", "/".join(parts)) or path


def main(n: int) -> None:
    import logging

    logging.getLogger("werkzeug").setLevel(logging.ERROR)
    import os

    import boto3
    from moto.server import ThreadedMotoServer

    moto = ThreadedMotoServer(port=0)
    moto.start()
    host, port = moto.get_host_and_port()
    s3 = f"http://{host}:{port}"
    coord = Proxy(s3)
    os.environ.update(
        AWS_ACCESS_KEY_ID="fg",
        AWS_SECRET_ACCESS_KEY="fg",
        AWS_REGION="us-east-1",
        AWS_ALLOW_HTTP="true",
        AWS_ENDPOINT_URL=coord.url,
    )
    boto3.client("s3", endpoint_url=s3, region_name="us-east-1").create_bucket(Bucket="fgbench")
    tmp = pathlib.Path(tempfile.mkdtemp(prefix="fg-logs-"))
    (tmp / "ops_logs.py").write_text(textwrap.dedent(OPS))
    sys.path.insert(0, str(tmp))
    import ops_logs as m

    print(f"machine: {hardware()}; {n} rows x 30 ms, 3 node runtimes, default commit interval")
    c = Cluster(tmp / "c", store="s3://fgbench/root")
    c.base.pop("FG_COMMIT_INTERVAL_MS")
    proxies = {}
    try:
        for h in ("a", "b", "c"):
            proxies[h] = Proxy(s3)
            c.node(h, AWS_ENDPOINT_URL=proxies[h].url)
        os.environ["FG_CA"] = c.ca
        p = fg.project("logs", cluster=c.address)
        t = p.table("nums", [{"id": f"r{i}", "x": i} for i in range(n)])
        t["d"] = fg.op(m.double)(t.x)
        for pr in [coord, *proxies.values()]:
            pr.requests.clear()
        start = time.time()
        job = p.run(t.d).wait(600)
        took = time.time() - start
        assert job.status == "succeeded", job._error
        print(f"job {took:.1f} s")
        for h, pr in proxies.items():
            puts = [r for r in pr.requests if r[0] in ("PUT", "POST")]
            nonblob = [r for r in puts if "/blobs.lance/" not in r[1]]
            logs = [r for r in nonblob if r[1].endswith(".fglog")]
            kinds = collections.Counter(what(r[1]) for r in nonblob)
            print(
                f"  {h}: {len(logs)} logs, {len(nonblob)} non-blob PUTs = {len(nonblob) / took:.3f}/s;"
                f" {dict(kinds)}"
            )
            print(f"     logs at {[round(r[2] - start, 1) for r in logs]} s")
        puts = [r for r in coord.requests if r[0] in ("PUT", "POST")]
        kinds = collections.Counter(what(r[1]) for r in puts)
        print(f"  coordinator: {len(puts)} PUTs = {len(puts) / took:.3f}/s; {dict(kinds)}")
        got = p.sql("SELECT count(*) AS n FROM nums WHERE d = 2 * x").to_pylist()[0]["n"]
        assert got == n, got
    finally:
        c.close()
        moto.stop()


if __name__ == "__main__":
    main(int(sys.argv[1]) if len(sys.argv) > 1 else 3600)
