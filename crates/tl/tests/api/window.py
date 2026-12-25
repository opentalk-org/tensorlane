"""The API at the address of `tl ui`, for one project and for a whole folder."""
import contextlib
import http.client
import json
import os
import signal
import subprocess
import time
from pathlib import Path

from tokens import PAGE, Client, sql

EDIT = {"Set": {"name": "KEY", "value": "hidden-value"}}


@contextlib.contextmanager
def opened(tl, folder, env, *options):
    command = [tl, "--json", "ui", "--port", "0", *options]
    window = subprocess.Popen(command, cwd=folder, env=env, stdout=subprocess.PIPE, text=True)
    try:
        line = window.stdout.readline()
        assert line, f"{command} ended without an address"
        address = json.loads(line)["url"].removeprefix("http://").rstrip("/")
        yield lambda: http.client.HTTPConnection(address, timeout=30)
    finally:
        window.terminate()
        window.wait(30)


def raw(connect, path, body="{}", **headers):
    connection = connect()
    connection.request("POST", path, body, {name.replace("_", "-"): text for name, text in headers.items()})
    answer = connection.getresponse()
    return answer.status, answer.read()


def visitors(connect, project, routes):
    """A read-only window: a token can do more than its visitors, and pages of
    other websites can do nothing."""
    guest = Client(connect, project)
    assert guest.call("Sql", sql("SELECT 1 AS n"))[0] == 200
    for operation, body, needs in (
        ("Secrets", EDIT, "secrets"),
        ("ChangeBranch", {"branch": "main", "change": "Delete"}, "branches"),
        ("Tokens", "List", "admin"),
    ):
        status, (failed,) = guest.call(operation, body)
        assert status == 403 and needs in failed["Failed"]["message"], failed
    assert guest.call("Permissions", None)[1][0] == {"Permissions": ["read"]}
    assert raw(connect, "/screen/tabs")[0] == 403
    assert guest.call("Sql", sql("SELECT 1 AS n"))[0] == 200


def names(connect, project):
    path = f"/v1/{project}/Resources"
    assert raw(connect, path, "")[0] == 200
    assert raw(connect, path, "", Host="evil.example")[0] == 403
    assert raw(connect, path, "", Host="ui.internal")[0] == 200
    assert raw(connect, path, "", Origin=PAGE)[0] == 403
    assert raw(connect, path, "", Origin="null")[0] == 403


def across(connect, project, admin):
    """What spans projects takes a token's own project only, and only a token
    that no table or branch limits."""
    _, narrow = admin.create("narrow", allow={"read": ["app.tlane:notes"]})
    _, branch = admin.create("branch", "viewer", branches=["exp/*"])
    _, viewer = admin.create("across", "viewer")

    def listed(token):
        headers = {"Authorization": f"Bearer {token}"} if token else {}
        status, body = raw(connect, "/v1/projects", "{}", **headers)
        assert status == 200, body
        return body.decode()

    seen = {name: listed(token) for name, token in
            {"visitor": None, "viewer": viewer, "narrow": narrow, "branch": branch, "unknown": "tl_wrong"}.items()}
    assert project in seen["visitor"] and project in seen["viewer"], seen
    for name in ("narrow", "branch", "unknown"):
        assert project not in seen[name], (name, seen[name])
    for token in (viewer, narrow, "tl_wrong"):
        status, body = raw(connect, "/screen/tabs", Authorization=f"Bearer {token}")
        assert status == 403 or json.loads(body) in ([], {"tabs": []}), (status, body)
    assert raw(connect, "/v1/projects", '{"unknown": 1}')[0] == 400
    assert raw(connect, "/v1/projects/dependencies", '{"unknown": 1}')[0] == 400
    # The reason for a refusal arrives though the upload was not read.
    status, body = raw(connect, "/v1/absent/BlobPut", bytes(30_000_000), Authorization=f"Bearer {viewer}")
    assert status == 404 and b"no project" in body, (status, body[:200])
    for name in ("narrow", "branch", "across"):
        assert admin.call("Tokens", {"Revoke": {"token": name}})[0] == 200


def exercise(tl, root, project, env, socket):
    """`socket` connects to the owner's own socket."""
    admin = Client(socket, project.name)
    _, secret = admin.create("window", "admin", origins=[PAGE])
    guarded = ["--open", "viewer", "--allow-host", "ui.internal"]
    with opened(tl, project, env, *guarded) as connect:
        visitors(connect, project.name, "/api/")
        names(connect, project.name)
        page = Client(connect, project.name, secret, origin=PAGE)
        answer = page.send("Secrets", "List")
        assert answer.status == 200 and answer.getheader("Access-Control-Allow-Origin") == PAGE
        assert Client(connect, project.name, "tl_wrong").call("Resources")[0] == 403

        # The window above owns the store's grant, so a folder's window
        # passes requests on to that owner.
        with opened(tl, root, env, "--scan", ".", *guarded) as scan:
            folder(scan, project.name, secret)
            across(scan, project.name, admin)
    # Without an owner the folder's window becomes it.
    stop_owner(project)
    with opened(tl, root, env, "--scan", ".", *guarded) as scan:
        folder(scan, project.name, secret)
    with opened(tl, project, env) as connect:
        anyone = Client(connect, project.name)
        assert anyone.call("Secrets", EDIT)[0] == 200
        assert anyone.call("Secrets", {"Remove": {"name": "KEY"}})[0] == 200
    assert admin.call("Tokens", {"Revoke": {"token": "window"}})[0] == 200


def stop_owner(project):
    """End the private host of a store and wait until it is released."""
    store = str(project / ".tensorlane").encode()
    hosts = []
    for process in Path("/proc").glob("[0-9]*"):
        with contextlib.suppress(OSError):
            words = (process / "cmdline").read_bytes().split(b"\0")
            if b"__host" in words and store in words:
                hosts.append(process)
    assert len(hosts) == 1, hosts
    os.kill(int(hosts[0].name), signal.SIGTERM)
    deadline = time.monotonic() + 30
    while hosts[0].exists():
        assert time.monotonic() < deadline, "the owner did not stop"
        time.sleep(0.02)


def folder(connect, project, secret):
    visitors(connect, project, f"/v1/{project}/ui/")
    names(connect, project)
    assert Client(connect, project, secret).call("Secrets", "List")[0] == 200
    assert Client(connect, "absent").call("Resources")[0] == 404
    # A stream passes line by line, and one connection serves many calls.
    stream = Client(connect, project).send("Health", {"watch": True})
    assert b"Health" in stream.readline()
    stream.close()
    connection = connect()
    connection.connect()
    first = connection.sock
    for _ in range(3):
        connection.request("POST", f"/v1/{project}/Resources", "")
        assert connection.getresponse().read()
    assert connection.sock is first
