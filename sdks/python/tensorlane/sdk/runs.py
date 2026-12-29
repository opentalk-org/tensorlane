"""Runs of a pipeline."""

import re

from .errors import ExecutionError, failure


COMMIT = re.compile("[0-9a-f]{64}")


def recorded(commit):
    """The code of a version, or of a Git commit. Nothing for the project's current code."""
    return {} if commit is None else {"source": {"Recorded" if COMMIT.fullmatch(commit) else "Commit": commit}}


def target(given):
    """What `tl run` accepts: a preset, `file.tlane`, `file.tlane:name` or a list of the last. For a file of any name,
    `{"File": {"path", "names"}}`."""
    if isinstance(given, dict):
        return given
    names = [one.partition(":") for one in ([given] if isinstance(given, str) else given)]
    path, colon, first = names[0]
    if not colon and len(names) == 1:
        return {"File": {"path": path, "names": []}} if path.endswith(".tlane") else {"Preset": path}
    if all(file == path and one for file, _, one in names):
        return {"File": {"path": path, "names": [one for _, _, one in names]}}
    raise TypeError("a target is a preset, a file.tlane or names of one file such as flow.tlane:metrics")


def waiting(timeout):
    return {"Wait": {"timeout_ms": None if timeout is None else int(timeout * 1000)}}


def again(db, branch, run, only_errors, filter, workers):
    return Run(db, db.one("Retry", "Run", {"branch": branch, "run": run, "workers": workers, "only_errors": only_errors, "filter": filter}))


class Run:
    """A handle on a run. `info` is what was last heard of it."""

    def __init__(self, db, info):
        self._db = db
        self._heard(info)
        self.id, self.branch = self.info["run"], self.info["branch"]

    def _heard(self, info):
        """Progress with `state` as a word and `commit` once there is one."""
        state = info["progress"]["state"]
        word, commit = (state, None) if isinstance(state, str) else next(iter(state.items()))
        self.info = {**info, **info["progress"], "state": word.lower(), "commit": commit}
        return self.info

    @property
    def commit(self):
        return self.info["commit"]

    def _observe(self, mode):
        return self._heard(self._db.one("Observe", "Run", {"branch": self.branch, "run": self.id, "mode": mode}))

    def status(self):
        return self._observe("Once")

    def watch(self):
        """Its progress, until it ends."""
        for reply in self._db._follow(lambda _: {"Observe": {"branch": self.branch, "run": self.id, "mode": "Watch"}}):
            yield self._heard(reply["Run"])

    def wait(self, timeout=None):
        """Ends with the run, or with a run still going once `timeout` seconds are over."""
        info = self._observe(waiting(timeout))
        if info["state"] in ("queued", "running") or info["commit"]:
            return info
        if error := info.get("error"):
            code, detail = (error, None) if isinstance(error, str) else next(iter(error.items()))
            message = detail if isinstance(detail, str) else f"run {self.id} failed: {code}"
            raise failure({"code": code, "message": message, "run": self.id})
        ended = "was cancelled" if info["state"] == "cancelled" else "failed"
        raise ExecutionError(f"run {self.id} {ended}", code=info["state"], run=self.id)

    def cancel(self):
        """False when it had ended."""
        return self._db.runs.cancel(self.id)

    def retry(self, *, only_errors=False, filter=None, workers=None):
        """Repeat failed work on its original inputs. `filter` chooses failed rows as `tl retry --filter` does."""
        return again(self._db, self.branch, self.id, only_errors, filter, workers)

    def errors(self):
        """Failed rows by operation."""
        return self.status().get("failures") or {}

    def logs(self):
        """What workers printed, as rows."""
        return self._db.sql("SELECT * FROM logs WHERE job = :run ORDER BY time, line", {"run": self.id}, at=self.branch)


class Runs:
    def __init__(self, db):
        self._db = db

    def _observe(self, run, mode):
        return self.of(self._db.one("Observe", "Run", {"branch": self._db.at, "run": run, "mode": mode}))

    def of(self, info):
        """A handle on a run that something else told of. Nothing is asked."""
        return Run(self._db, info)

    def get(self, run):
        return self._observe(run, "Once")

    def latest(self):
        return self.get(None)

    def wait(self, run=None, *, timeout=None):
        """A run, or the latest, once it ends or `timeout` seconds are over. A failed one is no error here."""
        return self._observe(run, waiting(timeout))

    def cancel(self, run):
        """False when it had ended."""
        return self._db.one("CancelRun", "Cancelled", run)

    def retry(self, run=None, *, only_errors=False, filter=None, workers=None):
        """As `Run.retry`. Without a run, the latest that failed."""
        return again(self._db, self._db.at, run, only_errors, filter, workers)

    def failed(self, *, after=None, prefix=""):
        """A page of failed runs, of the operations whose names start with `prefix`. `after` is `next` of the page before."""
        return self._db.one("Failures", "Failures", {"branch": self._db.at, "prefix": prefix, "after": after})
