"""Magic-byte MIME sniffing and binary/media cell streaming for the Fieldgraph Run IDE."""

from __future__ import annotations

import json
import mimetypes
from datetime import datetime
from typing import Any
from urllib.parse import quote

from fieldgraph.blob import Blob


def sniff_mime(head: bytes, name: str | None = None) -> str:
    """Detect MIME type from magic bytes first, falling back to filename extension."""
    h = head[:64]
    if h.startswith(b"\x89PNG\r\n\x1a\n"):
        return "image/png"
    if h.startswith(b"\xff\xd8\xff"):
        return "image/jpeg"
    if h.startswith((b"GIF87a", b"GIF89a")):
        return "image/gif"
    if len(h) >= 12 and h[:4] == b"RIFF":
        tag = h[8:12]
        if tag == b"WEBP":
            return "image/webp"
        if tag == b"WAVE":
            return "audio/wav"
        if tag == b"AVI ":
            return "video/x-msvideo"
    if h.startswith(b"BM"):
        return "image/bmp"
    if h.startswith(b"\x00\x00\x01\x00"):
        return "image/x-icon"
    if h.startswith((b"II*\x00", b"MM\x00*")):
        return "image/tiff"
    if len(h) >= 12 and h[4:8] == b"ftyp":
        brand = h[8:12]
        if brand in (b"avif", b"avis"):
            return "image/avif"
        if brand in (b"heic", b"heix", b"mif1"):
            return "image/heic"
        if brand in (b"M4A ", b"M4B "):
            return "audio/mp4"
        return "video/mp4"
    if h.startswith(b"ID3") or (len(h) >= 2 and h[0] == 0xFF and (h[1] & 0xE0) == 0xE0):
        return "audio/mpeg"
    if h.startswith(b"OggS"):
        return "audio/ogg"
    if h.startswith(b"fLaC"):
        return "audio/flac"
    if len(h) >= 12 and h[:4] == b"FORM" and h[8:12] == b"AIFF":
        return "audio/aiff"
    if h.startswith(b"\x1a\x45\xdf\xa3"):
        return "video/webm"
    if h.startswith(b"%PDF-"):
        return "application/pdf"
    if h.startswith(b"PK\x03\x04"):
        return "application/zip"
    if h.startswith(b"\x1f\x8b"):
        return "application/gzip"
    if h.startswith(b"\x28\xb5\x2f\xfd"):
        return "application/zstd"
    if h.startswith(b"PAR1"):
        return "application/vnd.apache.parquet"
    if h.startswith(b"ARROW1"):
        return "application/vnd.apache.arrow.file"
    low = h.lstrip().lower()
    if low.startswith((b"<svg", b"<?xml")) and b"<svg" in low:
        return "image/svg+xml"
    if low.startswith((b"<!doctype html", b"<html", b"<head", b"<body")):
        return "text/html"
    if name:
        guessed, _ = mimetypes.guess_type(name)
        if guessed:
            return guessed
    return "application/octet-stream"


def _peek_blob(blob: Blob) -> tuple[bytes, int | None]:
    size = blob.size
    try:
        end = min(64, size) if size is not None else 64
        head = blob._read(0, max(1, end)) if end > 0 else b""
        return head, blob.size if blob.size is not None else len(head)
    except Exception:  # noqa: BLE001
        return b"", size


def encode_cell_value(
    v: Any,
    *,
    job_id: str | None = None,
    table: str | None = None,
    row_id: str | None = None,
    col: str | None = None,
    max_len: int = 250_000,
) -> str:
    """Format a cell value for IDE JSON responses, turning Blobs/bytes into media descriptors."""
    if v is None:
        return "null"
    if isinstance(v, datetime):
        return v.isoformat()
    if isinstance(v, Blob):
        head, size = _peek_blob(v)
        mime = sniff_mime(head, v.blob_name)
        desc: dict[str, Any] = {
            "__fg_media__": True,
            "mime": mime,
            "size": size or 0,
            "name": v.blob_name or v.hash[:12],
            "hash": v.hash,
        }
        if job_id and table and row_id and col:
            desc["url"] = (
                f"/api/jobs/{quote(job_id, safe='')}/cell"
                f"?table={quote(table, safe='')}&id={quote(row_id, safe='')}&col={quote(col, safe='')}"
            )
        return json.dumps(desc, ensure_ascii=False)
    if isinstance(v, (bytes, bytearray, memoryview)):
        raw = bytes(v)
        mime = sniff_mime(raw[:64])
        desc = {"__fg_media__": True, "mime": mime, "size": len(raw), "name": col or "bytes"}
        if job_id and table and row_id and col:
            desc["url"] = (
                f"/api/jobs/{quote(job_id, safe='')}/cell"
                f"?table={quote(table, safe='')}&id={quote(row_id, safe='')}&col={quote(col, safe='')}"
            )
        if mime == "application/octet-stream":
            desc["hex"] = raw[:1024].hex()
        return json.dumps(desc, ensure_ascii=False)
    s = json.dumps(v, ensure_ascii=False, default=str) if isinstance(v, (dict, list)) else str(v)
    cap = max(4, min(max_len, 250_000))
    return s if len(s) <= cap else s[: cap - 1] + "…"


def fetch_cell_bytes(project: Any, job_id: str, table: str, row_id: str, col: str) -> tuple[bytes, str, str]:
    """Fetch raw bytes + sniffed MIME + filename for one cell (Blob, bytes, or text)."""
    res = project.trace(f"job:{job_id}", table, id=row_id)
    row = res.get("row")
    if not row or col not in row:
        raise FileNotFoundError(f"{table}.{col} for row {row_id!r} not found")
    v = row[col]
    if v is None:
        raise FileNotFoundError(f"{table}.{col} is null")
    if isinstance(v, Blob):
        data = v.read_bytes()
        name = v.blob_name or f"{col}_{v.hash[:8]}"
        return data, sniff_mime(data[:64], name), name
    if isinstance(v, (bytes, bytearray, memoryview)):
        data = bytes(v)
        return data, sniff_mime(data[:64]), f"{col}.bin"
    s = json.dumps(v, ensure_ascii=False, default=str) if isinstance(v, (dict, list)) else str(v)
    data = s.encode("utf-8", errors="replace")
    mime = sniff_mime(data[:64])
    if mime == "application/octet-stream":
        mime = (
            "application/json; charset=utf-8" if isinstance(v, (dict, list)) else "text/plain; charset=utf-8"
        )
    return data, mime, f"{col}.txt"


def serve_cell_response(handler: Any, job_id: str, qs: dict[str, list[str]]) -> None:
    """Serve raw cell bytes with HTTP Range (206) support for audio/video scrubbing & downloads."""
    table, row_id, col = (qs.get("table") or [""])[0], (qs.get("id") or [""])[0], (qs.get("col") or [""])[0]
    if not table or not row_id or not col:
        return handler._send_json(400, {"error": "missing table, id, or col"})
    try:
        with handler.server.fg_lock:
            data, mime, name = fetch_cell_bytes(handler.server.fg_project, job_id, table, row_id, col)
    except FileNotFoundError as exc:
        return handler._send_json(404, {"error": str(exc)})
    except Exception as exc:  # noqa: BLE001
        return handler._send_json(500, {"error": str(exc)})
    total, rng = len(data), handler.headers.get("Range")
    start, end, status = 0, total - 1, 200
    if rng and rng.startswith("bytes=") and total > 0:
        parts = rng[6:].split(",")[0].split("-", 1)
        start = int(parts[0]) if parts[0] else max(0, total - int(parts[1] or 0))
        end = int(parts[1]) if len(parts) > 1 and parts[1] else total - 1
        start, end = max(0, min(start, total - 1)), max(0, min(end, total - 1))
        if start <= end:
            status = 206
    chunk = data[start : end + 1] if total > 0 else b""
    handler.send_response(status)
    handler.send_header("Content-Type", mime)
    handler.send_header("Accept-Ranges", "bytes")
    handler.send_header("Content-Length", str(len(chunk)))
    if status == 206:
        handler.send_header("Content-Range", f"bytes {start}-{end}/{total}")
    if (qs.get("download") or ["0"])[0] == "1":
        safe = "".join(c if c.isalnum() or c in "._-" else "_" for c in name)
        handler.send_header("Content-Disposition", f'attachment; filename="{safe}"')
    handler.end_headers()
    handler.wfile.write(chunk)
