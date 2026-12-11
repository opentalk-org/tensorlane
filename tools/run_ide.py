"""Browser IDE server for Fieldgraph runs, resolved code, VS Code hovers, DAG, SQL, and replay."""

from __future__ import annotations

import argparse
import io
import json
import os
import sys
import threading
import zipfile
from datetime import datetime
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote, urlparse

import fieldgraph as fg

_TOOLS_DIR = str(Path(__file__).resolve().parent)
if _TOOLS_DIR not in sys.path:
    sys.path.insert(0, _TOOLS_DIR)

from run_ide_actions import (
    check_job_diagnostics,
    fetch_job_telemetry,
    filter_jobs_by_project,
    list_projects,
    lsp_request,
    pin_job,
    plan_job_overlay,
    sandbox_check_or_run,
    switch_project,
    tag_job,
)
from run_ide_assets import compute_live_job_ids, dispatch_assets_get
from run_ide_cache import dispatch_cache_get, dispatch_cache_post
from run_ide_inspect import (
    inspect_job_symbols,
    make_cache_dir,
    read_allowed_py_source,
    safe_job_dirname,
)
from run_ide_live import dispatch_live_get, dispatch_live_post
from run_ide_media import serve_cell_response
from run_ide_sql import fetch_sample_data, run_sql_query, trace_row_provenance

IDE_DIR = Path(__file__).with_name("ide")
MIME_TYPES = {
    ".html": "text/html; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".js": "application/javascript; charset=utf-8",
    ".svg": "image/svg+xml",
}

JOBS_SQL = """
SELECT id, name, description, status, submitted, started, finished,
       targets, inputs, options, git_commit, git_dirty_hash,
       client_host, error, pinned, tlane, trun, tvar
FROM fg.jobs
ORDER BY submitted DESC
"""


def _serialize_value(val: Any) -> Any:
    return val.isoformat() if isinstance(val, datetime) else val


def fetch_jobs(project: Any) -> list[dict[str, Any]]:
    """Query all jobs from `fg.jobs` and return JSON-serializable dicts."""
    rows = project.sql(None, JOBS_SQL).to_pylist()
    return [{k: _serialize_value(v) for k, v in row.items()} for row in rows]


def make_bundle_zip(job: dict[str, Any]) -> bytes:
    """Pack a job's pruned `tlane`, `trun`, and optional `tvar` into an in-memory zip."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for key, name in (("tlane", "pipeline.tlane"), ("trun", "pipeline.trun"), ("tvar", "pipeline.tvar")):
            if job.get(key):
                zf.writestr(name, job[key])
    return buf.getvalue()


class RunIdeServer(ThreadingHTTPServer):
    """HTTP server exposing the Run History IDE and `/api/*` JSON endpoints."""

    allow_reuse_address = True

    def __init__(self, addr: tuple[str, int], project: Any, store_label: str, project_name: str) -> None:
        self.fg_project = project
        self.fg_lock = threading.Lock()
        self.store_label = store_label
        self.project_name = project_name
        self.project_filter = project_name
        self._cache_tmp = make_cache_dir()
        self.cache_root = Path(self._cache_tmp.name)
        super().__init__(addr, RunIdeHandler)

    def server_close(self) -> None:
        super().server_close()
        self._cache_tmp.cleanup()


class RunIdeHandler(BaseHTTPRequestHandler):
    server: RunIdeServer

    def log_message(self, fmt: str, *args: Any) -> None:
        return

    def _send(self, code: int, content_type: str, body: bytes) -> None:
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(body)

    def _send_json(self, code: int, payload: Any) -> None:
        self._send(code, "application/json; charset=utf-8", json.dumps(payload, default=str).encode("utf-8"))

    def _find_job(self, job_id: str) -> dict[str, Any] | None:
        with self.server.fg_lock:
            jobs = fetch_jobs(self.server.fg_project)
        return next((j for j in jobs if j.get("id") == job_id), None)

    def _serve_asset(self, rel_name: str) -> None:
        clean = Path(rel_name).name
        if clean == "elk.bundled.js":
            elk = Path("/home/coder/projects/metrics-viewer/node_modules/elkjs/lib/elk.bundled.js")
            if elk.is_file():
                return self._send(HTTPStatus.OK, MIME_TYPES[".js"], elk.read_bytes())
        target = (IDE_DIR / clean).resolve()
        if target.parent != IDE_DIR.resolve() or not target.is_file():
            return self._send_json(HTTPStatus.NOT_FOUND, {"error": f"asset not found: {rel_name}"})
        self._send(
            HTTPStatus.OK, MIME_TYPES.get(target.suffix, "application/octet-stream"), target.read_bytes()
        )

    def _read_json_body(self) -> dict[str, Any] | None:
        ctype = (self.headers.get("Content-Type") or "").split(";", 1)[0].strip().lower()
        if ctype != "application/json":
            return None
        origin = self.headers.get("Origin")
        host = self.headers.get("Host")
        if origin and host and urlparse(origin).netloc != host:
            return None
        try:
            length = int(self.headers.get("Content-Length", "0"))
        except ValueError:
            return None
        if length <= 0 or length > 2_000_000:
            return None
        try:
            data = json.loads(self.rfile.read(length).decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            return None
        return data if isinstance(data, dict) else None

    def do_POST(self) -> None:
        try:
            self._handle_post()
        except Exception as exc:  # noqa: BLE001
            self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(exc)})

    def _handle_post(self) -> None:
        path = urlparse(self.path).path
        body = self._read_json_body()
        if body is None:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": "expected JSON object body"})
            return
        if path == "/api/sql":
            with self.server.fg_lock:
                res = run_sql_query(
                    self.server.fg_project,
                    self.server.cache_root,
                    None,
                    str(body.get("query") or ""),
                    scope="system",
                )
            return self._send_json(HTTPStatus.BAD_REQUEST if "error" in res else HTTPStatus.OK, res)
        if path == "/api/project":
            with self.server.fg_lock:
                res = switch_project(self.server, str(body.get("project") or ""))
            return self._send_json(HTTPStatus.BAD_REQUEST if "error" in res else HTTPStatus.OK, res)
        if path == "/api/lsp":
            res = lsp_request(body)
            return self._send_json(HTTPStatus.BAD_REQUEST if "error" in res else HTTPStatus.OK, res)
        if path == "/api/sandbox":
            with self.server.fg_lock:
                res = sandbox_check_or_run(
                    self.server.fg_project,
                    str(body.get("tlane") or ""),
                    str(body.get("trun") or ""),
                    body.get("tvar"),
                    mode=str(body.get("mode") or "check"),
                    target=body.get("target"),
                )
            return self._send_json(HTTPStatus.BAD_REQUEST if "error" in res else HTTPStatus.OK, res)
        if path.startswith("/api/live"):
            with self.server.fg_lock:
                res = dispatch_live_post(self.server.fg_project, path, body)
            if res is not None:
                return self._send_json(res[0], res[1])
        if path.startswith("/api/cache/"):
            with self.server.fg_lock:
                res = dispatch_cache_post(self.server.fg_project, self.server.store_label, path, body)
            if res is not None:
                return self._send_json(res[0], res[1])
        if path.startswith("/api/jobs/"):
            parts = path[len("/api/jobs/") :].split("/", 1)
            if len(parts) == 2:
                job_id, action = unquote(parts[0]), parts[1]
                match = self._find_job(job_id)
                if match is None:
                    self._send_json(HTTPStatus.NOT_FOUND, {"error": f"job {job_id!r} not found"})
                    return
                with self.server.fg_lock:
                    if action == "sql":
                        res = run_sql_query(
                            self.server.fg_project,
                            self.server.cache_root,
                            match,
                            str(body.get("query") or ""),
                            scope=str(body.get("scope") or "lane"),
                        )
                    elif action == "pin":
                        res = pin_job(self.server.fg_project, job_id)
                    elif action == "tag":
                        res = tag_job(self.server.fg_project, job_id, str(body.get("tag") or ""))
                    else:
                        self._send_json(HTTPStatus.NOT_FOUND, {"error": f"unknown route: {action}"})
                        return
                self._send_json(HTTPStatus.BAD_REQUEST if "error" in res else HTTPStatus.OK, res)
                return
        self._send_json(HTTPStatus.NOT_FOUND, {"error": f"not found: {path}"})

    def do_GET(self) -> None:
        try:
            self._handle_get()
        except Exception as exc:  # noqa: BLE001
            self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(exc)})

    def _handle_get(self) -> None:
        parsed = urlparse(self.path)
        path = parsed.path
        if path in ("/", "/index.html"):
            return self._serve_asset("index.html")
        if path.startswith("/assets/"):
            return self._serve_asset(path[len("/assets/") :])
        if path == "/api/meta":
            with self.server.fg_lock:
                lj = compute_live_job_ids(self.server.fg_project)
                projs = list_projects(self.server.fg_project, self.server.project_name)
            return self._send_json(HTTPStatus.OK, {"project": self.server.project_name, "project_filter": self.server.project_filter, "projects": projs, "store": self.server.store_label, "live_jobs": lj})
        if path == "/api/jobs":
            try:
                with self.server.fg_lock:
                    jobs = filter_jobs_by_project(fetch_jobs(self.server.fg_project), self.server.project_filter)
                    return self._send_json(HTTPStatus.OK, {"jobs": jobs})
            except RuntimeError as exc:
                return self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(exc)})

        if path == "/api/live":
            with self.server.fg_lock:
                res = dispatch_live_get(self.server.fg_project, path, parsed.query)
            if res is not None:
                return self._send_json(res[0], res[1])
        if path.startswith("/api/assets"):
            with self.server.fg_lock:
                res = dispatch_assets_get(self.server.fg_project, path)
            if res is not None:
                return self._send_json(res[0], res[1])
        if path.startswith("/api/cache/"):
            with self.server.fg_lock:
                res = dispatch_cache_get(self.server.fg_project, self.server.store_label, path, parsed.query)
            if res is not None:
                return self._send_json(res[0], res[1])

        if path.startswith("/api/jobs/"):
            rest = path[len("/api/jobs/") :]
            parts = rest.split("/", 1)
            if len(parts) == 2:
                self._handle_job_subroute(unquote(parts[0]), parts[1], parse_qs(parsed.query))
                return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": f"not found: {path}"})

    def _handle_job_subroute(self, job_id: str, action: str, qs: dict[str, list[str]]) -> None:
        match = self._find_job(job_id)
        if match is None:
            self._send_json(HTTPStatus.NOT_FOUND, {"error": f"job {job_id!r} not found"})
            return

        if action == "bundle":
            blob, fname = make_bundle_zip(match), safe_job_dirname(job_id)
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "application/zip")
            self.send_header("Content-Disposition", f'attachment; filename="{fname}.zip"')
            self.send_header("Content-Length", str(len(blob)))
            self.end_headers()
            self.wfile.write(blob)
            return
        if action == "py_source":
            req_path = (qs.get("path") or [""])[0]
            src = read_allowed_py_source(match, req_path)
            if src is None:
                return self._send_json(
                    HTTPStatus.NOT_FOUND, {"error": f"python source not accessible: {req_path}"}
                )
            return self._send_json(HTTPStatus.OK, src)
        if action in ("inspect", "diagnostics", "plan", "telemetry"):
            with self.server.fg_lock:
                res = {
                    "inspect": lambda: inspect_job_symbols(self.server.fg_project, match),
                    "diagnostics": lambda: check_job_diagnostics(
                        self.server.fg_project, self.server.cache_root, match
                    ),
                    "plan": lambda: plan_job_overlay(self.server.fg_project, self.server.cache_root, match),
                    "telemetry": lambda: fetch_job_telemetry(self.server.fg_project, job_id),
                }[action]()
            return self._send_json(HTTPStatus.OK, res)

        if action == "cell":
            return serve_cell_response(self, job_id, qs)

        if action == "trace":
            table = (qs.get("table") or [""])[0]
            row_id = (qs.get("id") or [""])[0]
            if not table or not row_id:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "missing table or id parameter"})
                return
            with self.server.fg_lock:
                res = trace_row_provenance(
                    self.server.fg_project, self.server.cache_root, match, table, row_id
                )
            code = HTTPStatus.BAD_REQUEST if "error" in res else HTTPStatus.OK
            self._send_json(code, res)
            return

        if action == "sample":
            table = (qs.get("table") or [""])[0]
            column = (qs.get("column") or [None])[0]
            sort_by = (qs.get("sort_by") or [None])[0]
            sort_dir = (qs.get("sort_dir") or ["asc"])[0]
            try:
                limit = int((qs.get("limit") or ["5"])[0])
                offset = int((qs.get("offset") or ["0"])[0])
                max_len = int((qs.get("max_len") or ["80"])[0])
            except ValueError:
                self._send_json(
                    HTTPStatus.BAD_REQUEST, {"error": "limit, offset, and max_len must be integers"}
                )
                return
            if not table:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": "missing table parameter"})
                return
            with self.server.fg_lock:
                sample = fetch_sample_data(
                    self.server.fg_project,
                    self.server.cache_root,
                    match,
                    table,
                    column=column,
                    limit=limit,
                    offset=offset,
                    max_len=max_len,
                    sort_by=sort_by,
                    sort_dir=sort_dir,
                )
            self._send_json(HTTPStatus.OK, sample)
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": f"unknown job route: {action}"})


def create_server(
    store: str,
    project_name: str,
    host: str = "127.0.0.1",
    port: int = 8765,
) -> RunIdeServer:
    proj = fg.project(project_name, store=store)
    return RunIdeServer((host, port), proj, store_label=store, project_name=project_name)


def main() -> None:
    parser = argparse.ArgumentParser(description="Fieldgraph Run History Browser IDE")
    parser.add_argument("--store", default=os.environ.get("FG_STORE", ".fg"), help="Store directory or URI")
    parser.add_argument("--project", default=os.environ.get("FG_PROJECT", "default"), help="Project name")
    parser.add_argument("--host", default="127.0.0.1", help="Bind host (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=8765, help="Bind port (default: 8765)")
    args = parser.parse_args()

    srv = create_server(args.store, args.project, host=args.host, port=args.port)
    host, port = srv.server_address[:2]
    print(
        f"Fieldgraph Run IDE listening on http://{host}:{port}  (project={args.project}, store={args.store})"
    )
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        srv.server_close()


if __name__ == "__main__":
    main()
