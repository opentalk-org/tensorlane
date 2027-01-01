"""One request and its answer as JSON lines. A stream that ends without its
final record is an error, never a short result."""

from collections import deque
import errno
import http.client
import json
import os
import secrets
import selectors
import shutil
import socket
import ssl
import subprocess
import sys
import threading
import time
from urllib.parse import quote, unquote, urlsplit

from .errors import ConnectionLost, DefinitionError, ExecutionError, TensorlaneError, failure

LINES, ARROW = "application/x-ndjson", "application/vnd.apache.arrow.stream"
TRIES = 3  # for a request that is safe to send again
CONNECT_S = 30
CHUNK = 1 << 16
LOST = (OSError, http.client.HTTPException)
LOOPBACK = {"localhost", "127.0.0.1", "::1"}
# `select` takes no descriptor from 1024 on, and epoll would open one for each look.
Selector = getattr(selectors, "PollSelector", selectors.DefaultSelector)
threads = threading.local()


def new_key():
    return secrets.token_hex(16)


class Abort:
    """Stops what one thread waits for, from another thread."""

    def __init__(self):
        # The lock is held during a shutdown, so none hits a connection that another request has by then.
        self.stopped, self._sock, self._lock = False, None, threading.Lock()

    def watch(self, sock):
        with self._lock:
            self._sock = sock
            if self.stopped:
                self._shut()

    def leave(self):
        """Stop nothing from here on. False when the connection was stopped, so nobody may use it again."""
        with self._lock:
            self._sock = None
            return not self.stopped

    def stop(self):
        with self._lock:
            self.stopped = True
            self._shut()

    def _shut(self):
        if self._sock:
            try:
                socket.socket.shutdown(self._sock, socket.SHUT_RDWR)
            except OSError:
                pass  # it has ended by itself


def current():
    return getattr(threads, "abort", None) or Abort()


def exchange(connection, method, route, body, headers, abort):
    abort.watch(connection.sock)
    try:
        try:
            connection.request(method, route, body, headers)
        except (BrokenPipeError, ConnectionResetError):
            # A server that rejects a large body answers before reading it all.
            if abort.stopped:
                raise
        return connection.getresponse()
    except BaseException:
        abort.leave()
        connection.close()
        raise


def readable(sock):
    with Selector() as selector:
        selector.register(sock, selectors.EVENT_READ)
        return bool(selector.select(0))


class Place:
    """Where a project answers, and the connections kept to it."""

    def __init__(self, url, project, token=None, ca=None, branch=None):
        self.url, self.project, self.token, self.branch = url, project, token, branch
        self.path = None if url.startswith("unix:") else urlsplit(url)
        if token and self.path and self.path.scheme != "https" and self.path.hostname not in LOOPBACK:
            raise DefinitionError(f"a token is not sent over plain http to {self.path.hostname}; use https", code="Definition")
        self.base = self.path.path.rstrip("/") if self.path else ""
        self.tls = trust(ca) if self.path and self.path.scheme == "https" else None
        self.idle = deque()

    def connection(self):
        while True:
            try:
                known = self.idle.pop()
            except IndexError:  # none, or another thread took the last
                break
            # The other side has nothing to say on an idle connection but its end.
            if not readable(known.sock):
                return known
            known.close()
        if self.path is None:
            made = http.client.HTTPConnection("localhost")
            made.sock = socket.socket(socket.AF_UNIX)
            made.sock.connect(self.url[5:])
            return made
        host = self.path.hostname, self.path.port
        made = (http.client.HTTPSConnection(*host, timeout=CONNECT_S, context=self.tls) if self.tls
                else http.client.HTTPConnection(*host, timeout=CONNECT_S))
        made.connect()
        made.sock.settimeout(None)
        made.sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
        return made


def trust(ca):
    """`ca` is a certificate as PEM text or, as a login keeps it, bytes of PEM or DER."""
    ca = bytes(ca) if isinstance(ca, list) else ca
    context = ssl.create_default_context(cadata=ca.decode() if ca and ca[:5] == b"-----" else ca)
    context.set_alpn_protocols(["http/1.1"])
    return context


def _binary():
    """`TL_BIN`, else the first `tl` beside this Python, on `PATH` or where the installer and Cargo put it.

    `tl` starts in the folder of the project, which must not supply it: nothing here is relative to that folder."""
    named, home = os.environ.get("TL_BIN"), os.path.expanduser("~")
    if named and os.path.dirname(named):
        return os.path.abspath(named)
    path = list(filter(os.path.isabs, os.environ.get("PATH", os.defpath).split(os.pathsep)))
    own = [os.path.join(home, ".local/bin"), os.path.join(home, ".cargo/bin")]
    places = path if named else [os.path.dirname(sys.executable or ""), *path, *own]
    found = (shutil.which(os.path.join(place, named or "tl")) for place in places if os.path.isabs(place))
    if program := next(filter(None, found), None):
        return program
    raise FileNotFoundError(errno.ENOENT, os.strerror(errno.ENOENT), named or "tl")


def find(address, *, token, project, ca, branch):
    if address.startswith("unix:"):
        if not project:
            raise TypeError("a unix: address needs project= or TL_PROJECT")
        return Place(address, project, token, branch=branch)
    if address.startswith(("http://", "https://")):
        base, _, named = address.rstrip("/").rpartition("/") if not project else (address.rstrip("/"), "", project)
        if not project and base.endswith(":/"):
            raise TypeError(f"which project? expected {address}/<project>")
        return Place(base, project or unquote(named), token, ca, branch)
    login = ":" in address and "/" not in address.partition(":")[2]
    command = ["--json", *(["--store", address] if login else []),
               *(["--branch", branch] if branch else []), "api"]
    try:
        done = subprocess.run([_binary(), *command], cwd=None if login else address, capture_output=True, text=True)
    except OSError as error:
        raise TensorlaneError(f"could not run tl for {address}: {error}. Install it, or connect to an https address") from error
    try:
        found = json.loads(done.stdout)
        return Place(found["url"], found["project"], found.get("token") if token is None else token, found.get("ca"), found["branch"])
    except (ValueError, KeyError):
        said = json.loads(done.stdout)["error"] if '"error"' in done.stdout else done.stderr.strip()
        raise TensorlaneError(f"could not reach {address}: {said}") from None


class Answer:
    """An open answer. Reading it to its end lets another call use its connection."""

    def __init__(self, place, connection, response, read, abort):
        self.place, self.connection, self.response, self.changes, self.abort = place, connection, response, not read, abort

    def lines(self):
        """Its records without the final one."""
        parts = []
        try:
            while chunk := self.response.read1(CHUNK):
                first, *rest = chunk.split(b"\n")
                parts.append(first)
                for part in rest:
                    line, parts = json.loads(b"".join(parts)), [part]
                    if line == "Done" or "Continue" in line or "Failed" in line:
                        self.close(ended=True)
                        if "Failed" in line:
                            raise failure(line["Failed"])
                        if line != "Done":
                            yield line
                        return
                    yield line
        except (*LOST, ValueError) as error:
            if isinstance(error, TensorlaneError):
                raise
            raise ConnectionLost("the answer was cut short", may_have_happened=self.changes) from error
        finally:
            self.close()
        raise ConnectionLost("the answer was cut short", may_have_happened=self.changes)

    def close(self, ended=False):
        connection, self.connection = self.connection, None
        if connection is None:
            return
        try:
            # What follows the final record is only the end of the body.
            if ended and self.response.read(1) == b"" and not self.response.will_close and self.abort.leave():
                return self.place.idle.append(connection)
        except LOST:
            pass
        self.abort.leave()
        connection.close()


class Wire:
    """A project as requests reach it. `find` is asked again once its owner left."""

    def __init__(self, find):
        self.find, self.lock, self.place = find, threading.Lock(), None
        # Whether rows of an edit go straight to storage. Every answer says so.
        self.direct = None

    def where(self):
        with self.lock:
            self.place = self.place or self.find()
            return self.place

    def send(self, operation, *body, read=False, key=None, arrow=False, abort=None):
        """`read` marks a request that changes nothing and `key` a change the owner does once: both may be sent again."""
        abort = abort or current()
        tries = 0
        while True:
            tries += 1
            place = self.where()
            headers = {"Accept": ARROW if arrow else LINES, "Content-Length": str(sum(map(len, body)))}
            headers |= {"Authorization": f"Bearer {place.token}"} if place.token else {}
            headers |= {"Idempotency-Key": key} if key else {}
            route = f"{place.base}/v1/{quote(place.project, safe='')}" + (f"/{operation}" if operation else "")
            sent = False
            try:
                connection = place.connection()
                sent = True
                answer = Answer(place, connection, exchange(connection, "POST", route, body, headers, abort), read, abort)
                response = answer.response
                refused = None if response.status == 200 else response.read()
            except LOST as error:
                self.place = None
                if tries < TRIES and (read or key or not sent) and not abort.stopped:
                    time.sleep(0.1 * tries)
                    continue
                raise ConnectionLost(f"no answer from {place.url}: {error}", may_have_happened=sent and not read) from error
            if (upload := response.getheader("tl-upload")) is not None:
                self.direct = upload == "direct"
            if refused is None:
                return answer
            answer.close(ended=True)
            # An owner that is leaving started nothing, so this is always safe.
            if response.status == 503 and tries < TRIES:
                self.place = None
                time.sleep(0.1 * tries)
                continue
            try:
                fault = json.loads(refused)["Failed"]
            except (ValueError, KeyError, TypeError):  # a proxy answered
                fault = {"code": "Runtime", "message": f"HTTP {response.status}: {refused[:200].decode(errors='replace')}"}
            raise failure(fault)

    def get(self, route, start, end):
        """The bytes `[start, end)` of a file link, or as many as one answer holds."""
        place = self.where()
        headers, abort = {"Range": f"bytes={start}-{end - 1}"}, current()
        try:
            connection = place.connection()
            answer = Answer(place, connection, exchange(connection, "GET", route, None, headers, abort), True, abort)
            data = answer.response.read()
        except LOST as error:
            raise ConnectionLost("the file was cut short", may_have_happened=False) from error
        answer.close(ended=True)
        if answer.response.status not in (200, 206):
            raise ExecutionError(f"could not read the file: HTTP {answer.response.status}", code="Runtime")
        return data

    def stream(self, operation, *body, **options):
        yield from self.send(operation, *body, **options).lines()

    def all(self, operation, *body, **options):
        return list(self.stream(operation, *body, **options))
