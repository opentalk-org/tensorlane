"""The same project and edits on a built-in node and on a remote one.

Each case of `CASES` plays its edits against both. Everything a user can see
must be equal: values, order, row IDs, recomputed rows and errors.
"""
import os
import shutil
import subprocess

import generators
import unions
from tensorlane import sdk

CASES = {"unions": unions, "generators": generators}


class Play:
    """One case on one of the two, and what was seen there."""

    def __init__(self, db, file):
        self.db, self.file, self.seen, self.known = db, file, [], {}

    def table(self, name):
        return self.db.table(f"{self.file}:{name}")

    def run(self, *names):
        """The recomputed rows of each target, or its error."""
        done = []
        for name in names:
            try:
                done.append(self.db.run(f"{self.file}:{name}").wait()["completed_rows"])
            except sdk.TensorlaneError as error:
                done.append(f"{type(error).__name__}: {error}")
        self.seen.append(done)
        return done

    def rows(self, name, column="value"):
        """Each row's ID and value in order. The IDs are unique."""
        found = self.db.sql(f'SELECT _id, {column} AS value FROM "{self.file}:{name}" ORDER BY _pos').all()
        found = [(row["_id"], row["value"]) for row in found]
        assert len({ident for ident, _ in found}) == len(found), name
        self.seen.append(found)
        return found


def folder(checkout, target, binary):
    """The same source and `tl.lock` as a project of its own, with a store on disk."""
    shutil.copytree(checkout, target, ignore=shutil.ignore_patterns(".git", ".tensorlane"))
    subprocess.run(("git", "init", "-q", target), check=True)
    git = ("git", "-c", "user.name=test", "-c", "user.email=test@example.org")
    subprocess.run((*git, "add", "--all"), cwd=target, check=True)
    subprocess.run((*git, "commit", "-qm", "same source"), cwd=target, check=True)
    os.environ.setdefault("TL_BIN", str(binary))
    return target


def compare(checkout, root, binary, check, start, remote):
    """`start` brings the source to a branch of the server, `remote` connects to one."""
    for case in CASES.values():
        for name, text in case.FILES.items():
            (checkout / name).write_text(text)
    check("check", "--update-lock", "--codegen")
    built_in = sdk.connect(folder(checkout, root / "folder", binary))
    for name, case in CASES.items():
        start(f"exp/{name}", f"{case.FILE}:{case.FIRST}")
        plays = [Play(db, case.FILE) for db in (built_in, remote(f"exp/{name}"))]
        for play in plays:
            case.play(play)
        one, two = (play.seen for play in plays)
        assert len(one) == len(two), name
        for step, (here, there) in enumerate(zip(one, two)):
            assert here == there, (name, step, here[:5], there[:5])
