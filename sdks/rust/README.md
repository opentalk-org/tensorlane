# Tensorlane for Rust

The async client for a project. The [Python](../python/README.md) and [JavaScript](../js/README.md) clients have the same calls.

```toml
[dependencies]
tl-client = { path = "sdks/rust" }
serde = { version = "1", features = ["derive"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

```rust
#[derive(serde::Deserialize)]
struct Metric { score: f64 }

let db = tl_client::connect("https://tl.company.com/demo").token("tl_…").open().await?;
let mut rows = db.sql("SELECT * FROM metrics WHERE score > ?").bind(0.5).rows::<Metric>().await?;
while let Some(row) = rows.next().await { println!("{}", row?.score); }
db.run("nightly").start().await?.wait().await?;
```

## Connect

`connect(address)`, then `.token()`, `.branch()`, `.commit()`, `.project()`, `.ca()` and `.open().await`

| Address | Opens |
| --- | --- |
| `""` | `TL_URL`, or else this folder |
| `"."`, `"../demo"` | a folder on this computer; its owner is started when none runs |
| `"https://host/project"` | a project of a server |
| `"cluster:project"` | a project of a login that `tl auth` saved |
| `"unix:/path/api.sock"` | a socket, with `.project()` |

`TL_TOKEN`, `TL_PROJECT` and `TL_BRANCH` are defaults. `branch` is used by every call that names none, and `commit` by every read without `at`. `db.on("exp/x")` is the same project on another branch.

A token is sent only over `https://`, to a socket or to this computer (`localhost`, `127.0.0.1` and `[::1]`). Any other `http://` address with a token is refused before anything is sent.

## Every call

Rows, edits and actor values are any type of yours with `serde`. `at` is a branch, a tag or a commit.

| Part | Calls |
| --- | --- |
| Read | `db.sql(statement)` and `db.inspect(statement, inspection)`, with `.bind(value)`, `.set(name, value)`, `.at(at)`, then `.rows()`, `.all()`, `.first()`, `.arrow()`; `db.schema(at)`, `db.snapshot_tables(commit, after)` |
| `db.table("a.tlane:x")` | `rows(Select { filter, sort, columns, after, limit, at, .. })`, `append`, `upsert`, `delete`, `edit(action, rows, coalesce_ms)`, `trace(row, column)` with `.at(at)`, `watch(since)` |
| `db.files()` | `put(data)` with `.ttl_s(seconds)`, `url(file, ttl_s)`, `read(file, range)` |
| Run | `db.plan(target)` and `db.run(target)`, or `plan_target` and `run_target`, with `.commit()`, `.branch()`, `.cache()`, `.from()`, `.locked()`, `.message()`, `.expect(plan)`, `.try_rows()`, then `.show()`, `.start()` or `.follow(debounce, idle)`; `db.plan_files(commit)`, `db.plan_fingerprint()` |
| `db.runs()` | `get(run)`, `latest()`, `of(info)`, `wait(run, limit)`, `cancel(run)`, `retry(run, only_errors, filter, workers)`, `failed(after)`, `failures(prefix, after)` |
| A run | `id()`, `info`, `status()`, `watch()`, `wait()`, `wait_for(limit)`, `cancel()`, `retry(only_errors, filter, workers)`, `errors()`, `logs()` |
| `db.actor("a.tlane:echo")` | with `.at(branch)` and `.commit(commit)`: `call(method, args)`, `stream(method, args)`, `method(method, args)` with `.named(name, value)`, `.input(stream)`, then `.result()` or `.stream()`; `close()` |
| Versions | `db.log(at, limit)`, `db.diff(before, after)`, `db.changes(from, to, file)`, `db.branches()`, `db.compare_branches(branch)`, `db.branch(name)`: `delete()`, `reset(to)`, `fast_forward(to)` |
| Tags and pins | `db.tags(after)`, `db.tag(name, run)`, `db.untag(name)`, `db.change_tag(name, commit, change)`, `db.pins()`, `db.pin(target, at)`, `db.unpin(id)` |
| Sharing | `db.share(table, at, columns, filter)`, `db.revoke_share(id)`, `db.transfer(Transfer::Fetch \| Pull \| Push, remote, url, branch, slice)`, `db.migrate_refs("object" \| "postgres")` |
| `db.code()` | `files()`, `read(path)`, `check()`, `format(path)`, `types(language)`, `editor(requests)`, after `.at(version)` for another version |
| `db.apps()` | `list()`, `views()`, `start(name)`, `stop(name)`, `status(name)` |
| `db.storage()` | `usage()`, `evicted(at)`, `collect(gc)`, `collected(gc)`, `candidates()`, `policy()`, `set_policy(policy)` |
| `db.secrets()` | `list()`, `get(name)`, `set(name, value)`, `remove(name)` |
| `db.tokens()` | `list()`, `create(name, preset, access)`, `revoke(token)` |
| Operate | `db.health()`, `db.resources()`, `db.doctor()`, `db.telemetry()`, `db.permissions()`, `db.services()`, `db.service(name)`: `scale(workers)`, `drain()`; `db.delete(confirm, force)` |
| `server(address, tokens, ca)`, `anonymous(address, ca)` | `projects()` with `.fingerprints(names)`, `project(name)`, `search(query)`, `dependencies()`, `impact(project)`, `screen()`: `tabs()`, `state(tab, full)`, `show(target, tab, options)`, `window(route, body)` |

## Errors

`Error::kind` is a `Kind`: `Definition`, `Schema`, `Planning`, `PermissionDenied`, `NotFound`, `PlanStale`, `VersionGone`, `RateLimited`, `Execution`, `Actor` or `ConnectionLost`. `may_have_happened` marks a change that was cut off before its answer.

## Tests

```sh
cargo test --locked -p tl-client
```

[examples/calls](examples/calls/main.rs) makes the calls against a real project.
