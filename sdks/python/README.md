# Tensorlane for Python

The client for a project (`tensorlane.sdk`), and the types that Python operations use. The [JavaScript](../js/README.md) and [Rust](../rust/README.md) clients have the same calls.

```sh
uv add ./sdks/python               # the client needs only the standard library
uv add './sdks/python[worker]'     # with PyArrow, for `.arrow()` and for running Python operations
```

```python
import tensorlane as tl

db = tl.connect("https://tl.company.com/demo", token="tl_…")
for row in db.sql("SELECT * FROM metrics WHERE score > ?", [0.5]):
    print(row["score"])
db.run("nightly").wait()
```

## Connect

`tl.connect(address=None, *, token=None, branch=None, commit=None, project=None, ca=None)`

| Address | Opens |
| --- | --- |
| none | `TL_URL`, or else this folder |
| `"."`, `"../demo"` | a folder on this computer; its owner is started when none runs |
| `"https://host/project"` | a project of a server |
| `"cluster:project"` | a project of a login that `tl auth` saved |
| `"unix:/path/api.sock"` | a socket, with `project=` |

`TL_TOKEN`, `TL_PROJECT` and `TL_BRANCH` are defaults. `branch` is used by every call that names none, and `commit` by every read without `at`. `db.on("exp/x")` is the same project on another branch.

A token is sent only over `https://`, to a socket or to this computer (`localhost`, `127.0.0.1` and `[::1]`). Any other `http://` address with a token is refused before anything is sent.

`tl.connect_async` takes the same arguments. Its calls are the same with `await`, and its rows and events are read with `async for`. `tl.server_async` and `tl.anonymous_async` do the same for `tl.server` and `tl.anonymous`.

## Every call

`at` is a branch, a tag or a commit.

| Part | Calls |
| --- | --- |
| Read | `db.sql(statement, params, at=)`, `db.inspect(statement, commit=)`, `db.schema(at=)`, `db.snapshot_tables(commit, after=)`. Rows: iterate, or `.all()`, `.first()`, `.batches()`, `.arrow()` |
| `db.table("a.tlane:x")` | `rows(where, params, sort=, columns=, after=, limit=, at=)`, `append`, `upsert`, `delete`, `edit(action, rows)`, `trace(row, column, at=)`, `watch(since)` |
| `db.files` | `put(data, ttl_s=)`, `url(file, ttl_s=)`, `read(file, range)` |
| Run | `db.plan(target)`, `db.run(target, commit=, branch=, message=, plan=, try_rows=, continuous=)`, `db.plan_files()`, `db.plan_fingerprint()` |
| `db.runs` | `get(run)`, `latest()`, `of(info)`, `wait(run, timeout=)`, `cancel(run)`, `retry(run, only_errors=, filter=, workers=)`, `failed(after=, prefix=)` |
| A run | `id`, `info`, `status()`, `watch()`, `wait(timeout)`, `cancel()`, `retry()`, `errors()`, `logs()` |
| `db.actor("a.tlane:echo", at=, commit=)` | `call(method, *args, **named)`, `stream(method, *args, **named)`, `close()` |
| Versions | `db.log()`, `db.diff(before, after)`, `db.changes(before, after)`, `db.branches(compare=)`, `db.branch(name)`: `delete()`, `reset(to)`, `fast_forward(to)` |
| Tags and pins | `db.tags(after=)`, `db.tag(name, run)`, `db.untag(name)`, `db.change_tag(name, commit, change)`, `db.pins()`, `db.pin(what, at=)`, `db.unpin(id)` |
| Sharing | `db.share(table, at=, columns=, filter=)`, `db.revoke_share(id)`, `db.fetch`, `db.pull` and `db.push(remote, url, branch, slice=)`, `db.migrate_refs("object" \| "postgres")` |
| `db.code` | `files()`, `read(path)`, `check()`, `format(path)`, `types(language)`, `editor(requests)`, each with `at=` |
| `db.apps` | `list()`, `views()`, `start(name)`, `stop(name)`, `status(name)` |
| `db.storage` | `usage()`, `evicted(at=)`, `collect(dry_run=)`, `candidates()`, `policy()`, `set_policy(policy)` |
| `db.secrets` | `list()`, `get(name)`, `set(name, value)`, `remove(name)` |
| `db.tokens` | `list()`, `create(name, preset=, allow=, branches=, expires=, limits=)`, `revoke(token)` |
| Operate | `db.health()`, `db.resources()`, `db.doctor()`, `db.telemetry()`, `db.permissions()`, `db.services()`, `db.service(name)`: `scale(count)`, `drain()`; `db.delete(confirm=, preview=)` |
| `tl.server(address, token=)`, `tl.anonymous(address)` | `projects()`, `project(name)`, `search(query)`, `dependencies()`, `impact(project)`, `screen`: `tabs()`, `state()`, `show(target)`, `window(route, body)` |

## Errors

Every error is a `tl.TensorlaneError`: `DefinitionError`, `SchemaError`, `PlanningError`, `PermissionDenied`, `NotFound`, `PlanStale`, `VersionGone`, `RateLimited` (`retry_after_ms`), `ExecutionError`, `ActorError` and `ConnectionLost`. `may_have_happened` marks a change that was cut off before its answer.

## Tests

```sh
uv run --project sdks/python --locked pytest sdks/python/tests/test_connection.py sdks/python/tests/test_parity.py
TL_BIN="$PWD/target/debug/tl" uv run --project sdks/python --locked pytest sdks/python/tests/test_sdk.py    # needs a built `tl`
```
