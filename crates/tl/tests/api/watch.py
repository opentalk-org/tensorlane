"""One request follows several tables and runs, and resumes after a position."""
import json

import source
from repeats import Keyed, new


def follow(api, watched):
    answer = api.begin("Watch", watched).getresponse()
    assert answer.status == 200, answer.read()
    while line := answer.readline():
        line = json.loads(line)
        yield line["Event"] if "Event" in line else line


def exercise(connect, project, publish, token=None):
    """Follows `repeats.runs`, whose branch it changes."""
    api, branch, table = Keyed(connect, project, token), "exp/repeat", "calc.tlane:result"
    deltas = lambda since=None: {"Subscribe": {"branch": branch, "table": table, "since": since}}
    watched = [deltas(), {"Subscribe": {"branch": branch, "table": "calc.tlane:none"}}, {"Health": {"watch": True}}]
    events, seen = follow(api, watched), {}
    while len(seen) < 3:
        event = next(events)
        seen.setdefault(event["of"], event)
    # One that fails ends alone, with the same error as anywhere else.
    fault = seen[1]["reply"]["Failed"]
    assert (fault["code"], fault["table"]) == ("NotFound", "calc.tlane:none"), fault
    assert "Health" in seen[2]["reply"]
    first = seen[0]
    assert first["position"] == first["reply"]["Delta"]["commit_id"], first

    # A run that changes the table reaches the stream that is already open.
    named = publish({"ops.py": source.OPS.replace("* 2", "* 5")}, "exp/five", "calc.tlane:result")
    target = {"File": {"path": "calc.tlane", "names": ["result"]}}
    run = {"plan": {"source": named, "selection": {"target": target}, "branch": branch}, "message": "changed"}
    started = api.send("Run", run, new())[1][0]["Run"]["progress"]
    second = next(event for event in events if event["of"] == 0 and event["position"] != first["position"])
    events.close()

    # Resuming after the first gives the second, and after the second nothing.
    # The run is over, so following it ends by itself.
    ended = {"Observe": {"branch": branch, "run": started["run"], "mode": "Watch"}}
    states, resumed = [], None
    for event in follow(api, [ended, deltas(first["position"])]):
        if event["of"] == 1:
            resumed = resumed or event
        else:
            states.append(event)
        if resumed and states and states[-1]["reply"] == "Done":
            break
    assert resumed["position"] == second["position"], (resumed, second)
    assert "Succeeded" in states[-2]["reply"]["Run"]["progress"]["state"], states
    quiet = [event["of"] for event in follow(api, [ended, ended]) if event != "Done"]
    assert set(quiet) == {0, 1}

    for refused in ([], ["Branches"], [{"Observe": {"branch": branch, "run": None, "mode": "Once"}}]):
        status, (failed,) = api.send("Watch", refused)
        assert status == 400 and "Watch follows" in failed["Failed"]["message"], failed
    _, made = api.send("Tokens", {"Create": {"name": "one table", "access": {"allow": {"read": ["calc.tlane:seed"]}}}})
    narrow = Keyed(connect, project, made[0]["Token"]["secret"])
    seed = {"Subscribe": {"branch": branch, "table": "calc.tlane:seed"}}
    assert narrow.send("Watch", [seed, deltas()])[0] == 403
    assert "Delta" in next(follow(narrow, [seed]))["reply"]
    assert api.send("Tokens", {"Revoke": {"token": "one table"}})[0] == 200
