"""The Tensorlane client. The calls are those of docs/sdk.md. Permissions,
limits and all logic are the server's."""

import json
import os
import re
import time

from .actor import Actor
from .data import Files, Rows, Table
from .errors import ConnectionLost, DefinitionError, ExecutionError, NotFound, failure
from .runs import Run, Runs, target
from .values import encode, parameters
from .wire import Wire, current, find, new_key

COMMIT = re.compile("[0-9a-f]{64}")
SECONDS = {"s": 1, "m": 60, "h": 3600, "d": 86400}
CHANGES = {"Run", "RunContinuous", "Retry", "CancelRun", "ChangeBranch", "ChangeTag", "Service", "Secrets", "Tokens", "Program", "Remove"}
CHECKOUT = {"checkout": True}


def connect(address=None, *, token=None, branch=None, commit=None, project=None, ca=None):
    """Open a project. `address` is a folder, `https://host/project`,
    `cluster:project` of a saved login or `unix:/path/api.sock`."""
    env = os.environ.get
    address = os.fspath(address) if address is not None else env("TL_URL") or "."
    branch = branch or env("TL_BRANCH")
    options = {"token": token or env("TL_TOKEN"), "project": project or env("TL_PROJECT"), "ca": ca, "branch": branch}
    return Project(Wire(lambda: find(address, **options)), branch, commit)


def revision(at):
    """`None` is the newest version, "" the empty one, and a dict the `source` of a plan or `CHECKOUT`."""
    return "Head" if at is None else "Empty" if at == "" else "Checkout" if at == CHECKOUT else at if isinstance(at, dict) else {"Commit": at}


class Part:
    def __init__(self, db):
        self._db = db


class Project:
    def __init__(self, wire, branch=None, commit=None):
        self.wire, self.branch_name, self.commit = wire, branch, commit
        self.files, self.code, self.runs, self.storage = Files(self), Code(self), Runs(self), Storage(self)
        self.secrets, self.tokens, self.apps = Secrets(self), Tokens(self), Apps(self)

    @property
    def at(self):
        """The branch of every call without `at`. Without one, what `tl` selects for the folder, or main."""
        return self.branch_name or self.wire.where().branch or "main"

    def many(self, operation, record, body=None, *, read=None):
        read = operation not in CHANGES if read is None else read
        body = b"" if body is None else encode(body)
        # A removal has no key: sent again, it would only find nothing left.
        key = None if read or operation == "Remove" else new_key()
        return [line[record] for line in self.wire.all(operation, body, read=read, key=key) if record in line]

    def one(self, operation, record, body=None, *, read=None):
        """One request and the record its answer holds, or None when it has none."""
        return next(iter(self.many(operation, record, body, read=read)), None)

    def _place(self, at=None):
        """A branch or tag by its name, a commit by its ID, or the `source` of a plan."""
        at = self.commit if at is None else at
        if isinstance(at, dict) or at and COMMIT.fullmatch(at):
            return self.at, at
        return at or self.at, None

    def _pinned(self, at):
        branch, commit = self._place(at)
        if not commit:
            newest = self.log(at=branch, limit=1)
            if not newest:
                raise NotFound(f"branch {branch!r} has no run yet")
            commit = newest[0]["commit"]
        return branch, commit

    def _follow(self, operation, position=None):
        """The answers of one operation. `operation(position)` is the request that continues after it."""
        while True:
            try:
                for line in self.wire.stream("Watch", encode([operation(position)]), read=True):
                    event = line["Event"]
                    if event["reply"] == "Done":
                        return
                    if isinstance(event["reply"], dict) and "Failed" in event["reply"]:
                        raise failure(event["reply"]["Failed"])
                    if event.get("position") is None or event["position"] != position:
                        position = event.get("position")
                        yield event["reply"]
                return
            except ConnectionLost:
                # An owner that left has a successor, which `find` reaches or
                # starts. An address that never answered is wrong, not restarting.
                if self.wire.direct is None or current().stopped:
                    raise
                time.sleep(0.25)

    # Data

    def sql(self, statement, params=None, *, at=None):
        branch, commit = self._place(at)
        query = {"statement": statement, "parameters": parameters(params)}
        return self._rows("Sql", {"branch": branch, "query": query, "pin": commit and [None, commit]})

    def inspect(self, statement, *, commit, live=False, block=None, position=None, trace=False, trace_column=None):
        """Rows of one version, or of one block of a table. `snapshot` then describes the version's tables."""
        read = {"commit": commit, "live": live, "block": block, "position": position, "trace": trace,
                **({"trace_column": trace_column} if trace_column else {})}
        query = {"statement": statement, "parameters": parameters()}
        return self._rows("Inspect", {"branch": self.at, "query": query, "read": read})

    def _rows(self, operation, body):
        return Rows(lambda arrow: self.wire.send(operation, encode(body), read=True, arrow=arrow))

    def table(self, address):
        return Table(self, address)

    def schema(self, *, at=None):
        branch, commit = self._place(at)
        return self.one("Schema", "Schema", {"branch": branch, **({"commit": commit} if commit else {})})

    # Runs

    def _request(self, what, commit, branch, cache, from_, locked):
        source = {} if commit is None else {"source": {"Recorded" if COMMIT.fullmatch(commit) else "Commit": commit}}
        return {**source, "selection": {"target": target(what), "from_ref": from_, "cache": cache}, "branch": branch or self.at,
                "local_branch": None, "user_branch": None, "locked": locked}

    def plan(self, what, *, commit=None, branch=None, cache=None, from_=None, locked=False):
        return self.one("Plan", "Plan", self._request(what, commit, branch, cache, from_, locked))

    def run(self, what, *, commit=None, branch=None, cache=None, from_=None, locked=False, message="", plan=None,
            try_rows=None, continuous=False, debounce_ms=200, idle_ttl_s=None):
        """A handle on the started run. With `continuous` it runs again as inputs change."""
        run = {"plan": self._request(what, commit, branch, cache, from_, locked), "message": message, "detach": True,
               "expected_plan_hash": plan["plan_hash"] if isinstance(plan, dict) else plan,
               **({} if try_rows is None else {"trial": {"rows": try_rows}})}
        if continuous:
            options = {"debounce_ms": debounce_ms, "idle_ttl_s": idle_ttl_s}
            return Run(self, self.one("RunContinuous", "Run", {"run": run, "options": options}))
        return Run(self, self.one("Run", "Run", run))

    def plan_files(self, *, commit=None):
        return self.one("PlanFiles", "PlanFiles", {"branch": self.at, "commit": commit})

    def plan_fingerprint(self):
        return self.one("PlanFingerprint", "PlanFingerprint", {"branch": self.at})

    # Versions

    def log(self, *, at=None, limit=20):
        branch, commit = self._place(at)
        return self.many("Log", "History", {"branch": branch, "limit": limit, **({"start": commit} if commit else {})})

    def diff(self, before, after):
        return self.many("Maintenance", "Change", {"Diff": {"range": f"{before}..{after}"}})

    def changes(self, before, after=None, *, path=None, old_path=None, line=0):
        """Changed lines and rows. A version is a commit, None for the newest, "" for the empty one or `CHECKOUT`."""
        file = {"file": {"path": path, "old_path": old_path, "from": line}} if path else {}
        return self.one("Changes", "Changes", {"branch": self.at, "from": revision(before), "to": revision(after), **file})

    def branches(self, *, compare=None):
        """Branches, or with `compare` how far each is ahead of and behind that one."""
        return self.one("BranchHeads", "BranchHeads", {"branch": compare}) if compare else self.many("Branches", "Branch")

    def branch(self, name):
        return Branch(self, name)

    def tags(self, *, after=None):
        return self.one("Tags", "Tags", {"after": after})

    def tag(self, name, run):
        self.one("ChangeTag", "Done", {"name": name, "commit": run.commit, "change": {"Create": {"run": run.id}}})

    def untag(self, name):
        tags = self.tags()
        commit = next((tag["commit"] for tag in tags["entries"] if tag["name"] == name), None)
        if commit is None:
            raise NotFound(f"no tag {name!r}", code="NotFound")
        self.one("ChangeTag", "Done", {"name": name, "commit": commit, "change": {"Remove": {"version": tags["version"]}}})

    def pins(self):
        return [change["Pin"] for change in self.many("Maintenance", "Change", "Pins")]

    def pin(self, what, *, at=None):
        return self.one("Maintenance", "Change", {"Pin": {"target": what, "reference": at}}, read=False)["Pin"]

    def unpin(self, id):
        self.one("Maintenance", "Change", {"Unpin": id}, read=False)

    # Actors and services

    def actor(self, name, *, at=None, commit=None):
        return Actor(self, name, at=at, commit=commit)

    def services(self):
        return self.one("OnlineServices", "OnlineServices")

    def service(self, name):
        return Service(self, name)

    # The project

    def health(self):
        return self.one("Health", "Health", {"watch": False})

    def resources(self):
        return self.one("Resources", "Resources")

    def doctor(self):
        return self.one("Doctor", "Resources", {"branch": self.at})

    def telemetry(self):
        return self.one("Telemetry", "Telemetry")

    def permissions(self):
        return self.one("Permissions", "Permissions")

    def delete(self, *, confirm=None, preview=None, force=False):
        """Delete all data of the project. Without `confirm`, its name, and the `preview` it is based on, only say what would go."""
        token = preview["token"] if isinstance(preview, dict) else preview
        return self.one("Remove", "Removal", {"confirm": confirm, "token": token, "force": force}, read=not confirm)


class Branch(Part):
    def __init__(self, db, name):
        super().__init__(db)
        self.name = name

    def _change(self, change):
        return self._db.one("ChangeBranch", "Moved", {"branch": self.name, "change": change})

    def delete(self):
        self._change("Delete")

    def reset(self, to):
        return self._change({"Reset": to})

    def fast_forward(self, to):
        return self._change({"FastForward": to})


class Service(Part):
    def __init__(self, db, name):
        super().__init__(db)
        self.name = name

    def _change(self, change):
        self._db.one("Service", "Done", {"name": self.name, "change": change})

    def scale(self, count):
        self._change({"Scale": count})

    def drain(self):
        self._change("Drain")


class Code(Part):
    def editor(self, requests, *, at=None):
        """Any request of `tl lsp`, as `{"path", "method", "params"}`."""
        branch, commit = self._db._place(at)
        return self._db.one("Editor", "Editor", {"branch": branch, "at": revision(commit), "requests": requests})

    def _ask(self, method, path="", params=None, at=None):
        (answer,) = self.editor([{"path": path, "method": method, "params": params or {}}], at=at)
        if answer.get("error"):
            raise DefinitionError(answer["error"], code="Definition")
        return answer.get("result")

    def files(self, *, at=None):
        return self._ask("tensorlane/files", at=at)

    def read(self, path, *, at=None):
        return self._ask("tensorlane/source", path, {"path": path}, at)

    def check(self, *, at=None):
        """`{"path", "diagnostics"}` for each pipeline that has any."""
        paths = [path for path in self.files(at=at) if path.endswith(".tlane")]
        asked = [{"path": path, "method": "textDocument/diagnostic", "params": {}} for path in paths]
        found = [(path, [{"message": answer["error"]}] if answer.get("error") else answer["result"]["items"])
                 for path, answer in zip(paths, self.editor(asked, at=at) if asked else [])]
        return [{"path": path, "diagnostics": diagnostics} for path, diagnostics in found if diagnostics]

    def format(self, path, *, at=None):
        return self._ask("textDocument/formatting", path, at=at)

    def types(self, language, *, at=None):
        """Source text in python, typescript or rust, with a type for the rows of each `type` in the project."""
        return self._ask("tensorlane/types", params={"language": language}, at=at)


class Storage(Part):
    def usage(self):
        return self._db.one("Storage", "Storage", {"Usage": {"branch": self._db.at}})

    def evicted(self, *, at=None):
        return self._db.one("Storage", "Storage", {"Evicted": {"commit": self._db._pinned(at)[1]}})

    def collect(self, *, dry_run=False, drop=None, policy=None, stamp=None):
        """Free space. A dry run only says what would go."""
        gc = {"dry_run": dry_run, "drop": drop, "policy": policy and json.dumps(policy), "stamp": stamp, "brief": True, "branch": self._db.at}
        return self._db.many("Maintenance", "Change", {"Gc": gc}, read=dry_run)[-1]["Collection"]

    def candidates(self):
        changes = self._db.many("Maintenance", "Change", {"Gc": {"dry_run": True, "drop": None, "branch": self._db.at}}, read=True)
        return [change["Candidate"] for change in changes if "Candidate" in change]

    def policy(self):
        return self._db.one("Maintenance", "Change", {"Policy": None})["Policy"]

    def set_policy(self, policy):
        return self._db.one("Maintenance", "Change", {"Policy": json.dumps(policy)}, read=False)["Policy"]


class Secrets(Part):
    def list(self):
        return self._db.one("Secrets", "Secrets", "List", read=True)

    def get(self, name):
        return self._db.one("Secrets", "Secret", {"Get": {"name": name}}, read=True)

    def set(self, name, value):
        self._db.one("Secrets", "Done", {"Set": {"name": name, "value": value}})

    def remove(self, name):
        self._db.one("Secrets", "Done", {"Remove": {"name": name}})


class Tokens(Part):
    def list(self):
        return self._db.one("Tokens", "Tokens", "List", read=True)

    def create(self, name, *, preset=None, allow=None, branches=None, origins=(), expires=None, limits=None):
        """`{"token", "secret"}`. The secret is shown only here. `allow` maps a permission to its items, or to True for all."""
        access = {"allow": {permission: None if items is True else items for permission, items in (allow or {}).items()},
                  "origins": list(origins), "limits": limits or {}, **({"branches": branches} if branches else {})}
        if expires:
            if not re.fullmatch(r"\d+[smhd]", expires):
                raise ValueError('expires is a number with s, m, h or d, such as "30d"')
            access["expires_at_s"] = int(time.time()) + int(expires[:-1]) * SECONDS[expires[-1]]
        return self._db.one("Tokens", "Token", {"Create": {"name": name, "preset": preset, "access": access}})

    def revoke(self, token):
        self._db.one("Tokens", "Tokens", {"Revoke": {"token": token}})


class Apps(Part):
    def list(self, *, at=None):
        return self._db.code._ask("tensorlane/apps", at=at)

    def views(self, *, at=None):
        """The paths of its HTML pages. `db.code.read` reads one."""
        return self._db.code._ask("tensorlane/views", at=at)

    def _program(self, name, change):
        body = {"branch": self._db.at, "name": name, "change": change}
        return self._db.one("Program", "Program", body, read=change == "Status")

    def start(self, name):
        """The port at the project's address where its page answers."""
        state = self._program(name, "Start")
        if state.get("error"):
            raise ExecutionError(state["error"], code="Runtime", output=state.get("output"))
        return state["port"]

    def stop(self, name):
        self._program(name, "Stop")

    def status(self, name):
        """Its port, or None while it does not run."""
        return self._program(name, "Status").get("port")
