"""Call a warm actor over HTTP, with values streamed both ways."""
import json
import secrets

from repeats import Keyed

FLOW = 'from "echo.py" import Echo\nactor echo = Echo(base=3)\nlet one = [1]\n'
LEAF = '''
from typing import AsyncIterator, Iterator


class Echo:
    def __init__(self, base: int):
        self.total = base

    def add(self, x: int) -> int:
        self.total += x
        return self.total

    def fail(self) -> int:
        raise ValueError("unlucky")

    def count(self, n: int) -> Iterator[int]:
        yield from range(n)

    async def double(self, values: AsyncIterator[int], last: int = -1) -> AsyncIterator[int]:
        async for value in values:
            yield value * 2
            if value == last:
                return
'''


class Session:
    """What an SDK's handle does. Each request continues the one before it."""

    def __init__(self, api, request):
        self.api, self.next = api, None
        (self.actor,) = [line["Actor"] for line in self.lines("OpenActor", request)]

    def lines(self, operation, *body):
        answer = self.api.begin(operation, body[0], rows=body[1:]).getresponse()
        assert answer.status == 200, answer.read()
        self.next = None
        while line := answer.readline():
            line = json.loads(line)
            if isinstance(line, dict) and "Continue" in line:
                self.next = line["Continue"]
            elif line != "Done":
                yield line

    def step(self, step):
        return self.lines("Continue", self.next, step)

    def call(self, method, *args, **more):
        return list(self.step({"Call": {"method": method, "args": args, **more}}))


def exercise(connect, project, publish, token=None):
    api = Keyed(connect, project, token)
    named = publish({"echo.tlane": FLOW, "echo.py": LEAF}, "exp/actor", "echo.tlane:one")
    request = {
        "lifetime": secrets.token_hex(16), "resume": False, "name": "echo.tlane:echo",
        "source": named, "branch": "exp/actor", "user_branch": None,
    }
    session = Session(api, request)
    assert session.actor["position"] == 0
    methods = session.actor["methods"]
    assert methods["count"]["yields"] and not methods["add"]["yields"], methods
    # Calls keep their order and their state, and a failed one ends nothing.
    assert session.call("add", 4) == [{"Returned": 7}]
    (raised,) = session.call("fail")
    assert raised["Raised"]["type"] == "ValueError" and "unlucky" in raised["Raised"]["message"], raised
    assert session.call("add", 1, kwargs={}) == [{"Returned": 8}]
    assert session.call("count", 3) == [{"Yield": 0}, {"Yield": 1}, {"Yield": 2}, {"Returned": None}]

    # Every value is answered before the next one is sent.
    feed = lambda name, *values, end=False: api.send("Feed", {"feed": name, "values": values, "end": end})[1][0]["Fed"]
    talk = session.step({"Call": {"method": "double", "args": [], "input": "values"}})
    name = next(talk)["Feed"]
    for value in (5, 6):
        assert feed(name, value) and next(talk) == {"Yield": value * 2}
    assert feed(name, end=True) and list(talk) == [{"Returned": None}]
    assert not feed(name, 1), "the call is over"
    # A method that has seen enough stops its caller, not the session.
    talk = session.step({"Call": {"method": "double", "args": [], "kwargs": {"last": 1}, "input": "values"}})
    name = next(talk)["Feed"]
    assert feed(name, 1, 2, 3) and list(talk) == [{"Yield": 2}, {"Returned": None}]
    assert session.call("add", 0) == [{"Returned": 8}]

    # Only its caller may go on with a session or feed it.
    other = api.send("Tokens", {"Create": {"name": "caller", "access": {"allow": {"call": ["echo.tlane:echo"]}}}})
    stranger = Keyed(connect, project, other[1][0]["Token"]["secret"])
    assert stranger.send("Continue", session.next, rows=["Close"])[0] == 404
    assert list(session.step("Close")) == []

    # The same lifetime goes on where it was. A lost call shows in its position.
    session = Session(api, request | {"resume": True})
    assert session.actor["position"] == 7, session.actor
    assert session.call("add", 2) == [{"Returned": 10}]
    # A caller that vanishes in the middle of a call frees the actor.
    talk = session.step({"Call": {"method": "double", "args": [], "input": "values"}})
    next(talk)
    talk.close()
    assert session.next is None

    # Callers that never come back do not keep the slots of others.
    left = [Session(api, {**request, "lifetime": secrets.token_hex(16)}) for _ in range(2)]
    assert left[0].call("add", 1) == [{"Returned": 4}]
    slots = api.send("Resources", None)[1][0]["Resources"]["execution_slots"]
    left += [Session(api, {**request, "lifetime": secrets.token_hex(16)}) for _ in range(slots)]
    ended = [one for one in left if api.send("Continue", one.next, rows=["Close"])[0] == 404]
    assert ended, "an idle session makes room"

    # `call` for one actor is enough to call it with code the project ran.
    assert stranger.send("OpenActor", {**request, "name": "echo.tlane:other"})[0] == 403
    assert stranger.send("OpenActor", {**request, "source": {"Tree": "1" * 40}})[0] == 403
    own = Session(stranger, {**request, "lifetime": secrets.token_hex(16)})
    assert own.call("add", 1) == [{"Returned": 4}] and own.call("add", 1) == [{"Returned": 5}]
    assert list(own.step("Close")) == []
    assert api.send("Tokens", {"Revoke": {"token": "caller"}})[0] == 200
