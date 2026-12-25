"""A run after an edit keeps the answers of the last REFRESH, never earlier ones."""

import socketserver
import threading
from contextlib import contextmanager

import pytest
import tensorlane as tl

from sdk_project import pipeline
from sdk_retry import invoke

PYTHON = """
from collections.abc import Iterator
import socket
import time

def ask(x: int) -> str:
    # A lookup counts only if the calls it saves cost twice its own time,
    # which has to hold on a busy machine too.
    time.sleep(0.05)
    with socket.create_connection(ADDRESS) as link:
        link.sendall(b"%d\\n" % x)
        answer = link.makefile().readline().strip()
    if answer == "fail":
        raise ValueError("no answer")
    return answer

def one(x: int) -> str:
    return f"{x}:{ask(x)}"

def two(x: int) -> tuple[str, int]:
    return f"{x}:{ask(x)}", x

def several(x: int) -> Iterator[str]:
    answer = ask(x)
    yield f"{x}:{answer}"
    yield f"{x}:{answer}"

def after(text: str) -> str:
    return f"{text}>{ask(-1)}"
"""

SOURCE = """
from "leaf.py" import {name}
external src: {{ key id: int, x: int }}
let data = sql`SELECT x FROM ${{src}} WHERE x >= 0 ORDER BY id`
"""
KINDS = {"one": "let out = one(data.x)\n", "two": "let (out, same) = two(data.x)\n",
         "several": "let out = several(data.x)\n"}


@contextmanager
def answers():
    """Every call gets the current answer, and `calls` lists the arguments."""
    class Handler(socketserver.StreamRequestHandler):
        def handle(self):
            x = int(self.rfile.readline())
            server.calls.append(x)
            self.wfile.write(f"{'fail' if x in server.failing else server.answer}\n".encode())

    class Server(socketserver.ThreadingTCPServer):
        daemon_threads = True

    with Server(("127.0.0.1", 0), Handler) as server:
        server.calls, server.failing, server.answer = [], set(), ""
        threading.Thread(target=server.serve_forever, daemon=True).start()
        yield server
        server.shutdown()


class Flow:
    def __init__(self, repo, server, flow):
        self.repo, self.server = repo, server
        pipeline(repo, flow, PYTHON.replace("ADDRESS", repr(server.server_address)))
        self.table = tl.connect(repo).table("flow.tlane:src")

    def edit(self, **rows):
        self.table.upsert([{"id": int(k[1:]), "x": x} for k, x in rows.items()])

    def run(self, answer, calls, *args, status="succeeded", command=("run", "flow.tlane")):
        self.server.answer = answer
        self.server.calls.clear()
        run = invoke(self.repo, *command, *args, status=0 if status == "succeeded" else 3)
        assert run["status"] == status, run
        assert sorted(self.server.calls) == sorted(calls), (answer, self.server.calls)
        return run

    def shows(self, *rows):
        got = [r["value"] for r in invoke(self.repo, "sql", 'SELECT value FROM "flow.tlane:out" ORDER BY _pos')]
        assert list(dict.fromkeys(got)) == list(rows), got


@pytest.mark.parametrize("kind", KINDS)
def test_an_edit_keeps_refreshed_answers(repo, kind):
    # The rows that the edit left alone went back to their first answers.
    with answers() as server:
        flow = Flow(repo, server, SOURCE.format(name=kind) + KINDS[kind])
        flow.edit(r0=0, r1=1, r2=2)
        flow.run("a", [0, 1, 2])
        flow.run("b", [0, 1, 2], "--cache", "REFRESH flow.tlane:out")
        flow.edit(r2=12)
        flow.run("c", [12])
        flow.shows("0:b", "1:b", "12:c")
        # The whole earlier input is back, but not its earlier answers.
        flow.edit(r2=2)
        flow.run("d", [])
        flow.shows("0:b", "1:b", "2:b")

        flow.run("e", [0], "--cache", f"REFRESH flow.tlane:out WHERE value = '0:b'")
        flow.edit(r2=13)
        flow.run("f", [13])
        flow.shows("0:e", "1:b", "13:f")

        flow.run("g", [1], "--cache", f"REFRESH flow.tlane:out WHERE value = '1:b'")
        flow.shows("0:e", "1:g", "13:f")
        flow.run("h", [], "--cache", "UNREFRESH flow.tlane:out")
        flow.edit(r2=14)
        flow.run("i", [14])
        flow.shows("0:e", "1:b", "14:i")


def test_each_branch_and_code_keeps_its_answers(repo):
    with answers() as server:
        flow = Flow(repo, server, SOURCE.format(name="one") + KINDS["one"])
        flow.edit(r0=0, r1=1)
        flow.run("a", [0, 1])
        flow.run("b", [], "--branch", "dev", "--from", "main")
        flow.run("c", [0, 1], "--cache", "REFRESH flow.tlane:out", "--branch", "dev")
        flow.edit(r1=11)
        flow.run("d", [11])
        flow.shows("0:a", "11:d")

        flow.run("e", [0, 11], "--cache", "REFRESH flow.tlane:out")
        code = (repo / "leaf.py").read_text()
        (repo / "leaf.py").write_text(code.replace('return f"{x}:{ask(x)}"', 'return f"{x}={ask(x)}"'))
        flow.run("f", [0, 11])
        (repo / "leaf.py").write_text(code)
        flow.edit(r1=12)
        flow.run("g", [12])
        flow.shows("0:e", "12:g")


def test_another_query_above_a_call_keeps_refreshed_answers(repo):
    # The call then has a new identity, and looked for the answers of anyone.
    with answers() as server:
        flow = Flow(repo, server, SOURCE.format(name="one") + KINDS["one"])

        def query(old, new):
            text = (repo / "flow.tlane").read_text()
            assert old in text
            (repo / "flow.tlane").write_text(text.replace(old, new))
            invoke(repo, "check", "--codegen", "--update-lock")

        flow.edit(r0=0, r1=1, r2=2, r3=3)
        flow.run("a", [0, 1, 2, 3])
        flow.run("b", [0, 1, 2, 3], "--cache", "REFRESH flow.tlane:out")
        query("x >= 0", "x >= 1")
        flow.run("c", [])
        flow.shows("1:b", "2:b", "3:b")
        flow.run("d", [2], "--cache", "REFRESH flow.tlane:out WHERE _pos = 1")
        flow.edit(r0=10)
        query("ORDER BY id", "ORDER BY id DESC")
        flow.run("e", [10])
        flow.shows("3:b", "2:d", "1:b", "10:e")


def test_a_whole_result_is_not_taken_from_before_a_refresh(repo):
    # Over a finished table a new call takes a whole earlier result with equal
    # input, also of a function too cheap for single answers.
    pipeline(repo, SOURCE.format(name="fast") + "let out = fast(data.x)\n", """
import uuid

def fast(x: int) -> str:
    return f"{x}:{uuid.uuid4()}"
""")
    tl.connect(repo).table("flow.tlane:src").upsert([{"id": i, "x": i} for i in range(3)])
    flow = (repo / "flow.tlane").read_text()

    def run(where, *args):
        (repo / "flow.tlane").write_text(flow.replace("x >= 0", where))
        invoke(repo, "check", "--codegen", "--update-lock")
        invoke(repo, "run", "flow.tlane:data")
        invoke(repo, "run", "flow.tlane:out", *args)
        return {r["value"] for r in invoke(repo, "sql", 'SELECT value FROM "flow.tlane:out"')}

    first = run("x >= 0")
    assert run("x > -1") == first, "an equal input needs no calls"
    second = run("x > -1", "--cache", "REFRESH flow.tlane:out")
    assert not first & second
    assert not first & run("x > -2")


def test_a_refresh_leaves_equal_rows_of_its_readers_alone(repo):
    reader = "let between = sql`SELECT value FROM ${first} ORDER BY value`\nlet out = after(between.value)\n"
    with answers() as server:
        flow = Flow(repo, server, SOURCE.format(name="one, after") + "let first = one(data.x)\n" + reader)
        flow.edit(r0=0, r1=1)
        flow.run("a", [0, 1, -1, -1])
        flow.run("b", [0, -1], "--cache", "REFRESH flow.tlane:first WHERE value = '0:a'")
        flow.edit(r1=11)
        flow.run("c", [11, -1])
        flow.shows("0:b>b", "11:c>c")


@pytest.mark.parametrize("where", ["", " WHERE _pos < 2"])
def test_a_retried_refresh_never_returns_to_earlier_answers(repo, where):
    with answers() as server:
        flow = Flow(repo, server, SOURCE.format(name="one") + KINDS["one"])
        flow.edit(r0=0, r1=1, r2=2)
        flow.run("a", [0, 1, 2])
        server.failing = {0}
        chosen = [0, 1] if where else [0, 1, 2]
        flow.run("b", chosen, "--cache", f"REFRESH flow.tlane:out{where}", status="partial")
        server.failing = set()
        flow.run("c", [0], command=("retry", "--only-errors"))
        rest = "2:a" if where else "2:b"
        flow.shows("0:c", "1:b", rest)
        flow.edit(r2=12)
        # The kept rows of the failed attempt are called once more.
        flow.run("d", [1, 12])
        flow.shows("0:c", "1:d", "12:d")
