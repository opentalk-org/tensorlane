"""Values that are easy to lose between pages and calls, and what a token may no longer do."""

import math
import time

from tensorlane import sdk

HARD, CLIPS, RESULT = "sdk.tlane:hard", "sdk.tlane:clips", "sdk.tlane:result"


def hard_pages(db, **_):
    """Every page of a table once, whatever values the pages end on."""
    hard, numbers = db.table(HARD), [math.nan, -math.inf, math.inf, None, 1.5, 0.0, -0.0, 0.1, 0.0, -0.0, 0.1]
    hard.append({"id": i, "f": f, "raw": bytes([i, 255]), "big": 2**53 + i} for i, f in enumerate(numbers))
    for column in ("f", "raw", "big"):
        for sort in (column, "-" + column):
            whole, pages, after = [row["id"] for row in hard.rows(sort=sort, limit=100).rows], [], None
            while (page := hard.rows(sort=sort, columns=["id"], limit=1, after=after)).rows:
                pages += [row["id"] for row in page.rows]
                if (after := page.next) is None:
                    break
            assert sorted(whole) == list(range(len(numbers))) and pages == whole, f"{sort}: {pages}, expected {whole}"


def refusals(db, connect, **_):
    def refused(call, kind):
        try:
            call()
        except kind:
            return
        raise AssertionError(f"expected {kind.__name__}")

    refused(lambda: db.untag("absent"), sdk.NotFound)
    refused(lambda: db.table(RESULT).trace(99), sdk.NotFound)
    refused(lambda: db.changes("absent", "absent"), sdk.TensorlaneError)
    # A token that may only edit does so at once, and no more.
    editor = connect(db.tokens.create("sdk editor", allow={"edit": [CLIPS]})["secret"])
    editor.table(CLIPS).append({"id": 90, "text": "edited", "size": 1, "sound": None})
    # The answer to an upload arrives though the server read none of it.
    reader = connect(db.tokens.create("sdk viewer", preset="viewer")["secret"])
    refused(lambda: reader.files.put(bytes(30_000_000)), sdk.PermissionDenied)
    # Values nobody reads take no turn of the actor.
    echo = db.actor("sdk.tlane:echo")
    echo.stream("count", 3)
    assert echo.call("add", 1) == 1
    echo.close()
    # Leaving values of a first call early leaves the actor usable.
    left = db.actor("sdk.tlane:echo")
    values = left.stream("count", 1_000_000)
    assert next(values) == 0
    getattr(values, "close", lambda: None)()
    assert left.call("add", 1) == 1
    left.close()
    # Idle handles make room for others, and closing them later is no error.
    idle = [db.actor("sdk.tlane:echo") for _ in range(db.resources()["execution_slots"] + 1)]
    assert [one.call("add", 1) for one in idle] == [1] * len(idle)
    for one in idle:
        one.close()


def followed_edits(db, **_):
    """A continuous run computes what an edit of this SDK changed."""
    version = db.log()[0]["commit"]
    follower = db.run("sdk.tlane:lengths", continuous=True, debounce_ms=50)
    db.table(HARD).append({"id": 70, "f": 1.0, "raw": b"", "big": 1})
    until = time.monotonic() + 40
    count = 'SELECT count(*) AS n FROM "sdk.tlane:lengths" WHERE big = 1'
    while True:
        try:
            if db.sql(count).first()["n"] == 1:
                break
        except (sdk.SchemaError, sdk.PlanStale):
            pass  # not computed yet
        assert time.monotonic() < until, follower.status()
        time.sleep(0.1)
    follower.cancel()
    # The code of an earlier version still runs after the edit, also where it was never committed.
    db.run("sdk.tlane:lengths", commit=version).wait()


def revoked_runs(db, connect, **_):
    """A continuous run ends with its token."""
    made = db.tokens.create("sdk runner", allow={"read": [RESULT], "run": [RESULT]})
    run = connect(made["secret"]).run(RESULT, continuous=True, debounce_ms=50)
    seen = db.runs.get(run.id)
    assert seen.status()["state"] == "running"
    db.tokens.revoke(made["token"]["id"])
    until = time.monotonic() + 20
    # One that ended is no longer known by its ID.
    while time.monotonic() < until:
        try:
            seen.status()
        except sdk.NotFound:
            return
        time.sleep(0.1)
    raise AssertionError("the run goes on without its token")
