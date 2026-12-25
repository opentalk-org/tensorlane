"""Run and read code over HTTP that `tl run` brought to the project."""
import json
import subprocess

FLOW = 'from "ops.py" import double\nlet seed = [1, 2]\nlet result = double(seed.value)\n'
OPS = "def double(x: int) -> int:\n    return x * 2\n"


def lines(connection, project, operation, body, token=None):
    """`body` is the request, then steps and raw bytes for an upload."""
    parts = [part if isinstance(part, bytes) else json.dumps(part).encode() + b"\n" for part in body]
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    connection.request("POST", f"/v1/{project}/{operation}", b"".join(parts), headers)
    answer = connection.getresponse()
    return answer.status, [json.loads(line) for line in answer.read().splitlines()]


def publisher(checkout, tl):
    """Returns the commit of `files` after `tl run` used it on `branch`."""
    identity = ("-c", "user.name=test", "-c", "user.email=test@example.org")

    def publish(files, branch, target):
        git = lambda *args: subprocess.run(("git", *args), cwd=checkout, check=True, capture_output=True, text=True).stdout
        for name, text in files.items():
            (checkout / name).write_text(text)
        # Beside other changes `tl run` would send the folder, not the commit.
        git("add", "--all")
        git(*identity, "commit", "-qm", branch)
        tl("--branch", branch, "run", target, "--json")
        return {"Commit": git("rev-parse", "HEAD").strip()}

    return publish


def exercise(connection, project, publish, token=None):
    """Returns the code of `result`, for the cases that run it again."""
    call = lambda operation, *body: lines(connection, project, operation, body, token)
    named = publish({"calc.tlane": FLOW, "ops.py": OPS}, "exp/first", "calc.tlane:result")
    target = {"File": {"path": "calc.tlane", "names": ["result"]}}
    run = {"plan": {"source": named, "selection": {"target": target}, "branch": "exp/sent"}, "message": "sent"}
    status, answer = call("Run", run)
    assert status == 200, answer
    ident = answer[0]["Run"]["progress"]["run"]
    wait = {"branch": "exp/sent", "run": ident, "mode": {"Wait": {"timeout_ms": 60_000}}}
    status, states = call("Observe", wait)
    assert "Succeeded" in states[-2]["Run"]["progress"]["state"], states[-2]
    query = {"statement": 'SELECT value FROM "calc.tlane:result" ORDER BY value', "parameters": {"positional": [], "named": {}}}
    _, rows = call("Sql", {"branch": "exp/sent", "query": query})
    assert rows[1]["Rows"] == [{"value": 2}, {"value": 4}], rows

    # The branch keeps that code: it can be read, planned and compared.
    read = [{"method": "tensorlane/source", "params": {"path": "ops.py"}}]
    _, (answer, _) = call("Editor", {"branch": "exp/sent", "requests": read})
    assert answer["Editor"][0]["result"] == OPS, answer
    status, (plan, _) = call("Plan", {"source": named, "selection": {"target": target}, "branch": "exp/sent"})
    assert status == 200 and "Plan" in plan, plan
    commit = states[-2]["Run"]["progress"]["state"]["Succeeded"]
    changed = publish({"ops.py": OPS.replace("* 2", "* 3")}, "exp/three", "calc.tlane:result")
    assert changed != named
    after = next(line["Branch"]["commit"] for line in call("Branches")[1][:-1] if line["Branch"]["name"] == "exp/three")
    status, (changes, _) = call("Changes", {"branch": "exp/sent", "from": {"Commit": commit}, "to": {"Commit": after}})
    assert status == 200 and [file["path"] for file in changes["Changes"]["files"]] == ["ops.py"], changes
    _, (heads, _) = call("BranchHeads", {"branch": "exp/sent"})
    assert "exp/sent" in [head["name"] for head in heads["BranchHeads"]], heads
    return named
