"""Shares, transfers between stores and the move of refs. They have routes of
their own instead of an operation."""

from .errors import ExecutionError


class Sharing:
    """These calls of a `Project`."""

    def _command(self, route, record, body):
        done = self.one(route, record, body, read=False)
        if done is None:
            raise ExecutionError(f"the answer has no {record}", code="Runtime")
        return done

    def share(self, table, *, at=None, columns=(), filter=None):
        """Copy a table of a branch, tag or commit for others to read. All its columns, if none are named. `filter` is a condition in SQL."""
        columns = [columns] if isinstance(columns, str) else list(columns)
        shared = self._command("share", "Share", {"at": at or self.at, "table": table, "columns": columns, "filter": filter})
        return {"columns": [], "filter_sql": None, **shared}  # which the server leaves out

    def revoke_share(self, share_id):
        """False when there was no such share."""
        return self._command("revoke_share", "Revoked", {"share_id": share_id})

    def _transfer(self, route, remote, url, branch, slice):
        return self._command(route, "Transferred", {"remote": remote, "url": url, "branch": branch, "slice": slice})

    def fetch(self, remote, url, branch, *, slice=None):
        """Read a branch of another store without copying it. `url` is where the server reaches that store, and `remote`
        is what this project calls it. `slice` is a query over one table that selects rows."""
        return self._transfer("fetch", remote, url, branch, slice)

    def pull(self, remote, url, branch, *, slice=None):
        """Copy a branch of another store into this one, as `fetch` names it."""
        return self._transfer("pull", remote, url, branch, slice)

    def push(self, remote, url, branch, *, slice=None):
        """Copy a branch of this store into another, as `fetch` names it."""
        return self._transfer("push", remote, url, branch, slice)

    def migrate_refs(self, to):
        """Keep the refs in `"object"` storage or in `"postgres"`."""
        return self._command("migrate_refs", "Migrated", {"to": to})
