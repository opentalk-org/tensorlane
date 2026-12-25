"""What spans projects: the list of a hosted server, and for a window over a
folder of them (`tl ui --scan`) also search, dependencies and its open tabs."""

import http.client
import json
import os

from .client import Project
from .errors import NotFound, PermissionDenied, TensorlaneError
from .values import encode
from .wire import LOST, Abort, ConnectionLost, Place, Wire, exchange


def server(address=None, *, token=None, tokens=None, ca=None):
    """`address` is that of the server or window, without a project. A token opens one project of a hosted server, `tokens` several."""
    address = address or os.environ.get("TL_URL") or ""
    if not address.startswith(("http://", "https://")):
        raise TypeError("which server? expected https://host")
    return Server(address.rstrip("/"), tokens or [token or os.environ.get("TL_TOKEN")], ca)


class Server:
    def __init__(self, address, tokens, ca):
        self._address, self._tokens, self._ca = address, tokens, ca
        self._wires = [Wire(lambda token=token: Place(address, "projects", token, ca)) for token in tokens]
        self.screen = Screen(self)

    def _ask(self, route, body, wire=None):
        return next((wire or self._wires[0]).stream(route, encode(body), read=True), None)

    def projects(self, *, fingerprints=()):
        """`fingerprints` names projects whose checkout to compare with an earlier plan."""
        body = {"fingerprints": list(fingerprints)}
        return [project for wire in self._wires for project in self._ask("", body, wire)["projects"]]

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
        return self._ask("search", {"query": query})

    def dependencies(self):
        return self._ask("dependencies", {})

    def impact(self, project):
        """What the checkout of `project` would recompute in the projects that use it."""
        return self._ask("impact", {"project": project})


class Screen:
    """The open Workbench tabs of a window."""

    def __init__(self, server):
        self._server = server

    def _window(self, route, body):
        place = self._server._wires[0].where()
        connection = place.connection()
        headers = {"Content-Type": "application/json", **({"Authorization": f"Bearer {place.token}"} if place.token else {})}
        try:
            answer = exchange(connection, "POST", f"{place.base}/screen/{route}", encode(body), headers, Abort())
            text = answer.read()
        except LOST as error:
            raise ConnectionLost(f"no answer from {place.url}: {error}", may_have_happened=True) from error
        finally:
            connection.close()
        try:
            value = json.loads(text)
        except ValueError:  # said in words
            value = {"error": text.decode(errors="replace") or "only `tl ui` has open tabs"}
        if answer.status != http.client.OK:
            raise (PermissionDenied if answer.status == 403 else TensorlaneError)(value.get("error"))
        return value

    def _tell(self, tab, ask, wait_ms):
        tab = tab or next((one["tab"] for one in self.tabs()), None)
        if not tab:
            raise NotFound("no Workbench tab is open")
        answer = self._window("ask", {"tabs": [tab], "ask": ask, "wait_ms": wait_ms})["answers"][tab]
        if answer.get("error"):
            raise TensorlaneError(answer["error"])
        return answer

    def tabs(self):
        """The one used last first."""
        return sorted(self._window("tabs", {})["tabs"], key=lambda tab: tab["focused_s"])

    def state(self, *, tab=None, full=False):
        """What a tab shows. `full` adds the visible rows and text."""
        return self._tell(tab, {"kind": "state", "full": full}, 5000)

    def show(self, target=None, *, tab=None, **options):
        """Open a table, file or operation, or `page="errors"` and the like, as `tl ui show` does."""
        return self._tell(tab, {"kind": "show", **({"target": target} if target else {}), **options}, 25000)
