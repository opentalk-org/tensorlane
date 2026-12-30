"""What spans projects: the list of a hosted server, and for a window over a
folder of them (`tl ui --scan`) also search, dependencies and its open tabs."""

import json

from .client import Project, default
from .errors import ExecutionError, NotFound, PermissionDenied, SchemaError, failure
from .values import encode
from .wire import LOST, ConnectionLost, Place, Wire, current, exchange

REFUSED = {400: "Definition", 401: "PermissionDenied", 403: "PermissionDenied", 404: "NotFound", 429: "RateLimited"}


def server(address=None, *, token=None, tokens=None, ca=None):
    """`address` is that of the server or window, without a project. A token opens one project of a hosted server, `tokens` several."""
    return Server(address, tokens or [default(token, "TL_TOKEN")], ca)


def anonymous(address=None, *, ca=None):
    """The same for whoever enters without a token. `TL_TOKEN` is not read, and no request carries a token."""
    return Server(address, [None], ca)


def better(one, known):
    """Whether `one` says what `known`, of another token, could not: its upstream (`to`), or an answer where that one failed."""
    return known.get("to") is None and one.get("to") is not None or bool(known.get("error")) and not one.get("error")


def union(lists, key):
    """Lists of several tokens as one, each entry once. The first stays unless a later one is better."""
    found = {}
    for one in (one for found_by_one in lists for one in found_by_one):
        if key(one) not in found or better(one, found[key(one)]):
            found[key(one)] = one
    return list(found.values())


class Server:
    def __init__(self, address, tokens, ca):
        address = (default(address, "TL_URL") or "").rstrip("/")
        if not address.startswith(("http://", "https://")):
            raise TypeError("which server? expected https://host")
        self._address, self._tokens, self._ca = address, tokens, ca
        self._wires = [Wire(lambda token=token: Place(address, "projects", token, ca)) for token in tokens]
        self.screen = Screen(self)

    def _ask(self, route, body, wire):
        return next(iter(wire.all(route, encode(body), read=True)), None)

    def _each(self, route, body):
        return [self._ask(route, body, wire) for wire in self._wires]

    def projects(self, *, fingerprints=()):
        """`fingerprints` names projects whose checkout to compare with an earlier plan."""
        body = {"fingerprints": list(fingerprints)}
        return [project for answer in self._each("", body) for project in answer["projects"]]

    def project(self, name, *, branch=None, commit=None):
        def opens():
            """Which token opens it."""
            places = [Place(self._address, name, token, self._ca) for token in self._tokens]
            for place in places[:-1]:
                try:
                    Project(Wire(lambda place=place: place), None, None).permissions()
                    return place
                except (NotFound, PermissionDenied):
                    pass
            return places[-1]
        return Project(Wire(opens), branch, commit)

    def search(self, query):
        """Tables, columns and operations by name. `pending` projects are not indexed yet: ask again."""
        found = self._each("search", {"query": query})
        if len(found) == 1:
            return found[0]
        # An answer only counts its projects. Their names tell which of them several tokens see.
        names = [project["name"] for answer in self._each("", {}) for project in answer["projects"]]
        projects, results = len(set(names)), union((one["results"] for one in found), encode)
        # An answer lists only its best results. Those left out are counted once where no project is shared, and else at least.
        total = sum if projects == len(names) else max
        return {"results": results, "failed": union((one["failed"] for one in found), lambda one: one["project"]),
                "matches": max(len(results), total(one["matches"] for one in found)), "projects": projects,
                "pending": total(one["pending"] for one in found)}

    def dependencies(self):
        found = self._each("dependencies", {})
        return {"projects": union((one["projects"] for one in found), lambda one: one["name"]),
                "edges": union((one["edges"] for one in found), lambda one: (one["from"], one["alias"]))}

    def impact(self, project):
        """What the checkout of `project` would recompute in the projects that use it."""
        found, refused = [], None
        for wire in self._wires:
            try:
                found.append(self._ask("impact", {"project": project}, wire))
            except (NotFound, PermissionDenied) as error:  # this token does not open the project
                refused = refused or error
        if not found:
            raise refused
        return {**found[0], "projects": union((one["projects"] for one in found), lambda one: one["project"])}


class Screen:
    """The open Workbench tabs of a window."""

    def __init__(self, server):
        self._server = server

    def window(self, route, body):
        """One request to the window itself. The routes are `tabs`, `ask` and `page`, which takes HTML."""
        place = self._server._wires[0].where()
        data = body.encode() if isinstance(body, str) else encode(body)
        headers = {"Content-Type": "text/html; charset=utf-8" if route == "page" else "application/json",
                   **({"Authorization": f"Bearer {place.token}"} if place.token else {})}
        connection = None
        try:
            connection = place.connection()
            answer = exchange(connection, "POST", f"{place.base}/screen/{route}", data, headers, current())
            text = answer.read().decode(errors="replace")
        except LOST as error:  # nothing happened where nobody took the connection
            raise ConnectionLost(f"no answer from {place.url}: {error}", may_have_happened=connection is not None) from error
        finally:
            if connection:
                connection.close()
        try:
            value = json.loads(text)
        except ValueError:  # said in words
            value = None
        if 200 <= answer.status < 300:
            if value is None:
                raise SchemaError(f"the window did not answer in JSON: {text[:200]}", code="Schema")
            return value
        unknown = "only `tl ui` has open tabs" if answer.status == 404 else f"the window answered {answer.status}"
        said, pause = value.get("error") if isinstance(value, dict) else None, answer.getheader("Retry-After") or ""
        raise failure({"code": REFUSED.get(answer.status, "Runtime"), "message": said or text or unknown,
                       **({"retry_after_ms": int(pause) * 1000} if pause.isdigit() else {})})

    def _tell(self, tab, ask, wait_ms):
        tab = tab or next((one["tab"] for one in self.tabs()), None)
        if not tab:
            raise NotFound("no Workbench tab is open", code="NotFound")
        answer = self.window("ask", {"tabs": [tab], "ask": ask, "wait_ms": wait_ms})["answers"][tab]
        if answer.get("error"):
            raise ExecutionError(answer["error"], code="Runtime")
        return answer

    def tabs(self):
        """The one used last first."""
        return sorted(self.window("tabs", {})["tabs"], key=lambda tab: tab["focused_s"])

    def state(self, *, tab=None, full=False):
        """What a tab shows. `full` adds the visible rows and text."""
        return self._tell(tab, {"kind": "state", "full": full}, 5000)

    def show(self, target=None, *, tab=None, **options):
        """Open a table, file or operation, or `page="errors"` and the like, as `tl ui show` does."""
        return self._tell(tab, {"kind": "show", **({"target": target} if target else {}), **options}, 25000)
