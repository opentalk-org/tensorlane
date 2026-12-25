"""Small editor-independent tl lsp client for regression tests and latency measurements."""
import json
import os
from pathlib import Path
import re
import statistics
import subprocess
import sys
import tempfile
import time

SOURCE = """from "ops.py" import reconcile
type Order { key id: str, user_id: str, amount: float }
external orders: Order
external payments: { uid: str, amount: float }
let balances = reconcile(
  orders.amount,
  payments.amount cogroup by orders.user_id == payments.uid,
)
"""


class Client:
    def __init__(self, tl, root):
        self.root = root
        self.document = {"uri": (root / "main.tlane").as_uri()}
        self.proc = subprocess.Popen([tl, "lsp"], cwd=root, stdin=subprocess.PIPE, stdout=subprocess.PIPE)
        self.seq = 0
        self.capabilities = self.call("initialize", {
            "capabilities": {}, "rootUri": root.as_uri(),
            "initializationOptions": {"tensorlane": {"watchFiles": True, "graphCommand": True}},
        })["capabilities"]
        self.call("initialized", {}, notify=True)
        self.call("textDocument/didOpen", {"textDocument": {
            **self.document, "languageId": "tlane", "version": 1, "text": SOURCE,
        }}, notify=True)

    def call(self, method, params, notify=False):
        self.seq += 1
        data = {"jsonrpc": "2.0", "method": method, "params": params}
        if not notify:
            data["id"] = self.seq
        msg = json.dumps(data).encode()
        self.proc.stdin.write(f"Content-Length: {len(msg)}\r\n\r\n".encode() + msg)
        self.proc.stdin.flush()
        if notify:
            return
        while True:
            headers = {}
            while line := self.proc.stdout.readline().strip():
                key, value = line.split(b":", 1)
                headers[key.lower()] = value
            res = json.loads(self.proc.stdout.read(int(headers[b"content-length"])))
            if "id" in res:
                assert res["id"] == self.seq and "result" in res, res
                return res["result"]

    def at(self, method, line, character, **kwargs):
        return self.call("textDocument/" + method, {
            "textDocument": self.document, "position": {"line": line, "character": character}, **kwargs,
        })

    def change(self, value, version):
        self.call("textDocument/didChange", {
            "textDocument": {**self.document, "version": version},
            "contentChanges": [{"text": value}],
        }, notify=True)

    def target(self):
        return self.call("tensorlane/target", {
            "textDocument": self.document, "position": {"line": 4, "character": 5},
        })

    def close(self):
        self.call("shutdown", {})
        self.call("exit", {}, True)
        assert self.proc.wait(timeout=5) == 0


def example(tl, root):
    subprocess.run(["git", "init", "-q"], cwd=root, check=True)
    (root / "main.tlane").write_text(SOURCE)
    (root / "ops.py").write_text("""from collections.abc import Iterator
def reconcile(orders: list[float], payments: Iterator[float]) -> float:
    return sum(orders) - sum(payments)
""")
    subprocess.run([tl, "check", "--codegen"], cwd=root, check=True, stdout=subprocess.DEVNULL)


def smoke(tl):
    with tempfile.TemporaryDirectory() as repo:
        root = Path(repo)
        example(tl, root)
        client = Client(tl, root)
        try:
            assert client.capabilities["experimental"]["tensorlane"]["version"] == 1
            original = client.target()
            assert original["key"] == "main.tlane:balances"
            assert client.at("codeLens", 4, 5)[0]["command"]["command"] == "tensorlane.graph"
            assert client.at("signatureHelp", 6, 11)["activeParameter"] == 1
            assert client.at("definition", 4, 16)["uri"] == (root / "ops.py").as_uri()
            source = root / "ops.py"
            source.write_text(source.read_text().replace(" - ", " + "))
            client.call("workspace/didChangeWatchedFiles", {
                "changes": [{"type": 2, "uri": source.as_uri()}],
            }, notify=True)
            assert client.target()["ops"] != original["ops"]
            client.change(SOURCE.replace("==", "="), 2)
            assert client.target() is None
            diag = client.at("diagnostic", 0, 0)
            fixes = client.at("codeAction", 0, 0, context={"diagnostics": diag["items"]})
            assert fixes[0]["edit"]["changes"][client.document["uri"]][0]["newText"] == "=="
            client.change(SOURCE + "let x = reconcile(orders.", 3)
            assert client.target() is None
            hints = client.at("completion", 8, len("let x = reconcile(orders."))
            assert "amount" in [h["label"] for h in hints]
            client.change(SOURCE + 'let view = sql`SELECT balance.value FROM ${balances} AS balance`', 4)
            report = client.at("diagnostic", 0, 0)
            assert report["items"] == [], report
            result = client.at("rename", 4, 6, newName="totals")
            assert len(result["changes"][client.document["uri"]]) == 2, result
            assert client.at("hover", 8, 45)["contents"]["value"].startswith("**table** `balances`")
        finally:
            client.close()
    print("LSP edits, SQL interpolation, rename and dependency invalidation passed")


def incomplete_edits(tl):
    with tempfile.TemporaryDirectory() as repo:
        root = Path(repo)
        example(tl, root)
        client = Client(tl, root)
        start = "let result = reconcile(scored."
        valid = SOURCE + """let scored = sql`SELECT user_id, amount AS score FROM ${orders}`
let result = reconcile(scored.score, payments.amount cogroup all)
external later: { flag: bool }
let other = reconcile(scored.score, payments.amount cogroup all)
"""
        broken = valid.replace("let result = reconcile(scored.score, payments.amount cogroup all)", start)
        renamed = broken.replace("AS score", "AS grade")
        try:
            for version, (source, column) in enumerate([
                (valid, "score"), (broken, "score"), (renamed, "grade"),
                (valid.replace("AS score", "AS grade"), "grade"), (valid, "score"),
            ], start=2):
                client.change(source, version)
                report = client.at("diagnostic", 0, 0)
                assert any(item["severity"] == 1 for item in report["items"]) == (source != valid), report
                fields = client.at("completion", 9, len(start))
                assert {item["label"] for item in fields} == {"user_id", column}, fields
                assert client.at("definition", 11, 14)["uri"] == (root / "ops.py").as_uri()
                assert client.at("signatureHelp", 9, len(start))["activeParameter"] == 0
                assert client.at("signatureHelp", 10, len("external later")) is None
                assert client.at("signatureHelp", 11, len("let other = reconcile(scored.score, "))["activeParameter"] == 1
                assert bool(client.target()) == (source == valid)
                assert client.at("diagnostic", 0, 0) == report
            other = root / "sibling.tlane"
            other.write_text("let syntax_error = (")
            client.call("workspace/didChangeWatchedFiles", {
                "changes": [{"type": 1, "uri": other.as_uri()}],
            }, notify=True)
            assert client.target() is None
            assert other.as_uri() in client.at("diagnostic", 0, 0)["relatedDocuments"]
            assert "score" in {i["label"] for i in client.at("completion", 9, len(start))}
        finally:
            client.close()
    print("Current SQL columns, signatures and definitions survived partial edits and a broken sibling")


def benchmark(tl):
    for size in (1, 101, 501):
        with tempfile.TemporaryDirectory() as repo:
            root = Path(repo)
            example(tl, root)
            for i in range(size - 1):
                (root / f"data{i}.tlane").write_text(f"let input{i} = [1,2,3]\n")
            client = Client(tl, root)
            times = []
            for _ in range(31):
                start = time.perf_counter()
                result = client.at("hover", 4, 5)
                times.append(1000 * (time.perf_counter() - start))
                assert "value: float" in result["contents"]["value"], result
            print(f"{size} files, cold {times[0]:.2f} ms, warm median {statistics.median(times[1:]):.3f} ms")
            client.close()


def vscode(tl, executable, nested=False):
    tests = Path(__file__).resolve().parent
    with tempfile.TemporaryDirectory() as work:
        base = Path(work)
        workspace = base / "projects"
        root = workspace / "first" if nested else workspace
        root.mkdir(parents=True)
        example(tl, root)
        env = os.environ.copy()
        settings = {"telemetry.telemetryLevel": "off", "git.enabled": False, "update.mode": "none"}
        if nested:
            sibling = workspace / "second"
            sibling.mkdir()
            example(tl, sibling)
            home = base / "home"
            install = home / ".local" / "bin"
            install.mkdir(parents=True)
            (install / "tl").symlink_to(tl)
            env["HOME"] = str(home)
            env["PATH"] = os.pathsep.join(d for d in env["PATH"].split(os.pathsep) if not (Path(d) / "tl").exists())
        else:
            settings["tensorlane.executable"] = str(tl)
        user = base / "profile" / "User"
        user.mkdir(parents=True)
        (user / "settings.json").write_text(json.dumps(settings))
        # The `code` launcher detaches and exits 0 before any test ran: ask for the host's own word.
        host = subprocess.run([
            executable, "--disable-gpu", "--disable-workspace-trust", "--skip-welcome",
            f"--user-data-dir={user.parent}", f"--extensions-dir={base / 'extensions'}",
            f"--extensionDevelopmentPath={tests.parent / 'vscode'}",
            f"--extensionTestsPath={tests / 'vscode.cjs'}", str(workspace),
        ], timeout=90, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        passed = re.search("^.*Tensorlane VS Code smoke test passed.*$", host.stdout, re.MULTILINE)
        if host.returncode or not passed:
            raise SystemExit(f"{host.stdout}\nVS Code tests did not pass. Give the program itself, not the `code` launcher.")
        print(passed[0])


if __name__ == "__main__":
    binary = Path(sys.argv[1]).resolve()
    if "--benchmark-only" not in sys.argv:
        smoke(binary)
        incomplete_edits(binary)
    benchmark(binary)
    if "--vscode" in sys.argv:
        code = sys.argv[sys.argv.index("--vscode") + 1]
        vscode(binary, code)
        vscode(binary, code, nested=True)
