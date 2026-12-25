# Tensorlane SDK and API

> **Status:** the Python, JavaScript/TypeScript and Rust SDKs have every call on this page, and the Workbench, views and apps use them. Not built yet: page entries for apps in `tl.toml`, apps on worker nodes of a hosted server, and `db.apps.start`, `.stop`, `.status` and `db.delete` for a client connected to a folder. Those four need the address of a `tl ui --scan`, also where a plain `tl ui` answers, and `db.delete` also works on a server. *New* marks what the engine could not do before this work and *changed* an operation whose request changes. What was left out is under [Later](#later).

Everything a project can do is one list of operations. The `tl` command, the Workbench, apps and the SDKs for Python, JavaScript/TypeScript and Rust all call that list, on a laptop and on a server. Every SDK covers all of it.

```python
import tensorlane as tl

db = tl.connect("https://tl.company.com/demo_rl", token=TOKEN, branch="exp/labels")
db.table("data.tlane:labels").append([{"clip": "a1", "label": "speech"}])

run = db.run("pipeline.tlane:metrics", branch="exp/labels")
for status in run.watch():
    print(status.completed_rows)

print(db.sql("SELECT domain, avg(score) AS score FROM metrics GROUP BY domain", at="exp/labels").all())
```

## One API

```text
tl command ── host.sock / TLS frames ──┐
                                       ├─> authorize(token, Operation) ─> execute ─> tl-coord::Project
Workbench, SDKs, apps ── HTTP ─────────┘
```

- `tl_api::Operation` is the API. A feature is one variant, one permission and one handler. No route has logic of its own.
- HTTP is a second encoding beside the `tl` command's frames. It decodes a request once into an `Operation` and calls the same `execute`. Results go to a sink that each transport implements. There is no internal call from one transport to the other, as [service boundaries](requirements.md#service-boundaries) require.
- `tl ui` and `tl server` serve the same HTTP code. They differ in TLS, who is trusted and which catalog they open.
- The `tl` command keeps its frames, because they carry large local results in shared memory.
- The app API (`/api/*`), its token checks and the Workbench's own `/v1/<project>/ui/*` handlers are removed once their callers have moved.

## Connect

`connect` is the only entry point. It replaces both `tl.open` and today's `tl.connect`.

| Address | Reaches |
| --- | --- |
| none, or a path such as `"."` | The project at that folder. Starts its owner when none is running. |
| `"cluster:audio"` | A hosted project through a saved login |
| `"https://host/project"` | A project on a server |
| `"http://host:port/project"` | A project in someone's `tl ui` |
| `"unix:/path/api.sock"` | A local owner directly. `tl app run` uses it |

`tl.server(url, token=…)` reaches the server or scan itself, for the [calls over several projects](#projects). `TL_URL`, `TL_TOKEN` and `TL_BRANCH` supply defaults, and `tl app run` sets them for an app: `TL_URL` is the owner's `unix:` address, or the server's for a hosted project. `ca=` adds a private trust root.

For a folder or a login, the SDK runs `tl api --json` once per client (*new*). It picks the store by the [usual precedence](cli.md#configuration), starts the owner if needed and prints how to reach it. The rules therefore live only in `tl`, not in three SDKs. An address with `http` needs no `tl` installed.

A local owner serves HTTP on `api.sock` beside `host.sock` (*new*), which only the same account can open. A request there without a token may do everything. A request with a token gets only what the token allows, so an app stays within its list. The owner may exit when idle. The SDK then connects to its successor or starts one, and repeats only requests that were never sent or carry an [idempotency key](#wire-format).

In a page opened by the Workbench, `tl.connect()` takes no address and never sees a token. The Workbench forwards its calls with the page's own permissions. A page opened at an older version reads that version and changes nothing.

## Calls

Names below are Python's. TypeScript uses `camelCase`, Rust uses `snake_case`. Python has the same calls under `tl.connect_async`. TypeScript and Rust are asynchronous only. `at=` accepts a branch, tag or commit and defaults to the client's branch. For source and `changes` it also accepts the local checkout as it is now: `tl.CHECKOUT`, `{ checkout: true }` or `Revision::Checkout`.

Python and TypeScript take options as arguments. In Rust the ones of a query or run are methods before it is sent, as in the [example](#languages): `db.run(target).branch(b).start()`, `db.plan(target).show()`, `db.run(target).follow(debounce, idle)` for `continuous=True`, and `db.code().at(version).read(path)`.

### Data

| Call | Does | Permission | Operation |
| --- | --- | --- | --- |
| `db.sql(query, params, at=)` | Runs read-only SQL. The result iterates over rows and streams. `.all()` collects, `.arrow()` returns Arrow batches | `read` | `Sql` |
| `db.table(t).rows(where=, sort=, columns=, after=, limit=)` | Pages through rows without writing SQL | `read` | `Sql` |
| `db.table(t).append(rows)`, `.upsert(rows)`, `.delete(keys)` | Edits an `external` table. Returns the commit. `coalesce_ms=` groups frequent writes on a local store. A hosted server still commits each edit on its own, at most 8,192 rows of a table with a key, and refuses edits that overlap with `PlanStale` | `edit` | `Edit` (*changed*) |
| `db.inspect(query, commit=, block=)` | Runs SQL over one version, or one block of a table. The result also describes the version's tables, as the Workbench's grid needs | `read` | `Inspect` |
| `db.table(t).trace(row, column=)` | Shows which rows and code produced a value | `read` | `Inspect` |
| `db.table(t).watch(since=)` | Streams changes after a commit, or from the table's first one | `read` | `Subscribe`, several in one `Watch` |
| `db.schema(at=)` | Tables, columns, actors and apps | `read` | `Schema`, `SnapshotTables` |
| `db.files.put(data)` | Uploads bytes. Python also takes a file, folder or iterable, and TypeScript a `Blob` or stream. Python and Rust hold all of it in memory. The result goes into a row | `edit` | `BlobPut` |
| `db.files.url(file, ttl_s=)`, `.read(file, range=)` | A temporary link for audio, images and video, or the bytes | `read` | `BlobSign` (*changed*) |

### Runs

| Call | Does | Permission | Operation |
| --- | --- | --- | --- |
| `db.plan(target, commit=, cache=, from_=)` | Shows what a run would do | `read` | `Plan` (*changed*), `PlanInputs` |
| `db.plan_files(commit=)` | Shows what a run of each file would do. `code` accepts its `source` as a version, and so does `changes` where the project has a checkout | `read`, `code` | `PlanFiles` (*new*) |
| `db.plan_fingerprint()` | Says cheaply whether an earlier plan is still current | `read` | `PlanFingerprint` (*new*) |
| `db.run(target, commit=, branch=, message=, cache=, from_=, plan=, try_rows=, locked=)` | Starts a run and returns a handle. `target` is a preset, table or list | `run` | `Run` (*changed*) |
| `db.run(…, continuous=True, debounce_ms=)` | Keeps running as inputs change | `run` | `RunContinuous` |
| `db.runs.get(id)`, `.latest()` | A handle on an existing run | `read` | `Observe` |
| `run.status()`, `.watch()`, `.wait(timeout=)` | Progress once, streamed or until it ends | `read` | `Observe` |
| `run.cancel()` | Stops it | `run` | `CancelRun` |
| `run.retry(only_errors=, filter=, workers=)` | Repeats failed work on its original inputs | `run` | `Retry` |
| `run.errors()`, `.logs()` | Failed rows and worker output | `read` | `Observe`, `Sql` |
| `db.runs.failed(after=)` | Lists failed runs | `read` | `Failures` |

A run uses the code the project already has: the checkout of a local folder, otherwise that of the branch head. `commit=` names an older Git commit that the project ran, or a version, whose uncommitted changes are then used too. `try_rows=` computes only the first rows of each table, into `try/<branch>`, which replaces the previous try. `tl run` sends new code to a server, as before.

`run.wait` raises when a run fails, is cancelled or conflicts, and returns a partial result as such. A timeout leaves the run active.

### Code

| Call | Does | Permission | Operation |
| --- | --- | --- | --- |
| `db.code.files(at=)`, `.read(path, at=)` | The source of a version | `read` | `Editor` (*new*) |
| `db.code.check(at=)`, `.format(path, at=)`, `.types(language, at=)` | Diagnostics, formatted text and row types for `python`, `typescript` or `rust`, without running | `read` | `Editor` (*new*) |
| `db.code.editor(requests, at=)` | Hover, definitions and the other `tl lsp` requests | as above | `Editor` (*new*) |

### Versions

| Call | Does | Permission | Operation |
| --- | --- | --- | --- |
| `db.log(at=, limit=)` | History | `read` | `Log` |
| `db.diff(before, after)` | Changed code, outputs and metrics | `read` | `Maintenance` |
| `db.changes(before, after, path=, old_path=, line=)` | Changed lines and rows, as the Workbench's Changes page | `read` | `Changes` (*new*) |
| `db.branches(compare=)` | Branches, with commits ahead and behind | `read` | `Branches`, `BranchHeads` (*new*) |
| `db.branch(name).delete()`, `.reset(to)`, `.fast_forward(to)` | Moves or removes a branch | `branches` | `ChangeBranch` |
| `db.tags()`, `.tag(name, run)`, `.untag(name)` | Names a run | `read`, `branches` | `Tags`, `ChangeTag` |
| `db.pins()`, `.pin(target, at=)`, `.unpin(id)` | Protects results from cleanup | `read`, `branches` | `Maintenance` |

### Actors and services

| Call | Does | Permission | Operation |
| --- | --- | --- | --- |
| `db.actor(name).call(method, *args)` | Calls a warm actor. Calls on one handle keep their order | `call` | `OpenActor`, over HTTP *new* |
| `db.actor(name).stream(method, *args)` | The same for a method that yields, with input streamed too | `call` | `OpenActor`, over HTTP *new* |
| `db.services()` | Rate, latency and queue of each service | `read` | `OnlineServices` |
| `db.service(name).scale(n)`, `.drain()` | Changes its capacity | `services` | `Service` (*new*) |

An open handle keeps a worker slot until `close()`. After five idle seconds it gives the slot up if other work waits for one, and the next call opens it again with its recorded state. A new commit on the handle's branch ends its state: calls then raise `PlanStale`, and a new handle starts afresh.

HTTP callers reach an actor through the server, which adds one hop but works from a browser. `tl` keeps the direct connection to the worker.

### Project

| Call | Does | Permission | Operation |
| --- | --- | --- | --- |
| `db.health()`, `.resources()`, `.doctor()`, `.telemetry()` | Activity, workers, checks and counters | `read` | `Health`, `Resources`, `Doctor`, `Telemetry` |
| `db.permissions()` | What the caller may do here | any | `Permissions` (*new*) |
| `db.storage.usage()`, `.evicted(at=)` | What takes space and what was dropped | `read` | `Storage` (*new*) |
| `db.storage.collect(dry_run=, drop=, policy=, stamp=)`, `.candidates()`, `.policy()`, `.set_policy(policy)` | Frees space and sets what to keep. A dry run can try a policy. With its `stamp`, a clean-up is refused once anything changed | `storage` | `Maintenance` |
| `db.secrets.list()`, `.set(name, value)`, `.remove(name)` | Stores secrets. Listing returns names only | `secrets` | `Secrets` (*new*) |
| `db.secrets.get(name)` | Returns one value | `read-secret` | `AppSecret`, renamed `Secret` |
| `db.tokens.list()`, `.create(…)`, `.revoke(id)` | Manages [tokens](#tokens). `create` returns the secret once | `admin` without limits | `Tokens` (*new*) |
| `db.apps.list(at=)`, `.views(at=)`, `.start(name)`, `.stop(name)` | The apps in `tl.toml` and the pages in `views/`. Listing them needs no pipeline that compiles | `read`, `services` | `Editor`, `Program` (*new*) |
| `db.delete(confirm=, preview=, force=)` | Deletes all data of the project. Without arguments it only returns what would go | `delete` | `Remove` (*new*) |

`db.delete` needs the project's name as `confirm=` and the preview it is based on, so it never deletes more than was shown. It refuses while a run is active or another project depends on it, as `tl store rm` does. Git, sources and secrets stay.

`db.apps.start` runs the program beside the owner in a local project, through `tl ui --scan`. On a hosted server it will run on a worker node that allows apps, never on the server itself (*not built yet*, so a hosted server refuses it). Its page is served on an origin of its own in both cases, so it cannot act as the Workbench.

### Projects

| Call | Does | Permission |
| --- | --- | --- |
| `server.projects()`, `.project(name)` | The projects the token may read | `read` |
| `server.search(text)` | Tables, columns and operations across them | `read` |
| `server.dependencies()`, `.impact(project)` | Which project uses which, and what a change would recompute | `read` |
| `server.screen.tabs()`, `.state()`, `.show(target)` | Sees and controls [open Workbench tabs](cli.md#see-and-control-open-tabs) | `screen` |

On a hosted server each token opens one project, so `tl.server(url, tokens=[…])` accepts several and `.project(name)` uses the first one that project takes. `.projects()` leaves out a token narrowed to tables or branches, which still opens its project by name.

These calls span projects, so they belong to the process that serves them rather than to a project's operations. `search`, `dependencies`, `impact` and `screen` exist only in `tl ui` today, and it covers several projects with `--scan`.

### Left to the `tl` command

These have no server to ask, or act on files of the machine they run on: `init`, `check --update-lock`, `fmt` and `check --codegen` when they write to a checkout, `lsp` over stdio, starting `ui`, `server` and `node`, scaling or draining a node on its own machine, `fetch`, `pull` and `push` between projects, saved logins, and backup, restore and migration, which need the owner stopped. Hosted projects are declared in `server.toml`.

## Tokens

A token belongs to one project. It is a list of permissions, and most can be narrowed to named items. This one kind replaces today's roles, shares and app tokens.

```sh
tl auth token create ci --allow run=nightly --only-branch 'exp/*' --expires 30d
tl auth token create labeler --allow read=data.tlane:clips --allow edit=data.tlane:labels
tl auth token create anna --preset developer
tl auth token ls
tl auth token revoke labeler
```

```python
db.tokens.create("labeler",
                 allow={"read": ["data.tlane:clips"], "edit": ["data.tlane:labels"]},
                 expires="30d", limits={"requests_per_s": 20})
```

| Permission | Allows | Narrow to |
| --- | --- | --- |
| `read` | Rows, files, history, source, plans and progress | tables |
| `edit` | Changing `external` tables, uploading files | tables |
| `run` | Starting, stopping and retrying code the project already has | presets, targets |
| `code` | Sending new code to compile or run, which `tl run` does | — |
| `call` | Calling actors | actors |
| `branches` | Moving and deleting branches, tags, pins, transfers by `tl` | — |
| `services` | Scaling services, starting and stopping apps | — |
| `use-secret` | Starting runs whose code uses a secret, without seeing it | names |
| `read-secret` | Reading a secret's value | names |
| `secrets` | Setting, listing and removing secrets | — |
| `storage` | Freeing space, changing what is kept | — |
| `workers` | Joining as a worker, nothing else | — |
| `screen` | Seeing and controlling open tabs | — |
| `delete` | Deleting the project's data | — |

| Preset | Contains | Replaces |
| --- | --- | --- |
| `viewer` | `read` | |
| `client` | `read`, `run`, `code` | role `client` |
| `editor` | `read`, `edit`, `run`, `call` | |
| `developer` | `editor`, `code`, `branches`, `services`, `screen` | |
| `admin` | everything | role `owner` |
| `worker` | `workers` | role `node` |

A preset is a starting list. `--allow` adds to it. Options that narrow the whole token:

| Option | Effect |
| --- | --- |
| `--only-branch` | Branches it may read, run on, edit and move. Patterns such as `exp/*` |
| `--origin` | Web origins allowed to use it, exact, never `*`. None by default |
| `--expires` | When it stops working |
| `--limit` | `requests_per_s`: one too many gets `RateLimited`. `rows`, `bytes`: a larger answer fails and is never cut short. `upload_bytes_per_min`: further uploads wait. An app's token has all four |

### Rules

- **Only an unlimited `admin` token creates, lists and revokes tokens**, and so does the account that runs a local owner. A token with any limit, even an expiry, cannot, because it could otherwise make one without that limit.
- **Revoking is immediate.** Open streams end too. Tokens that a revoked token created keep working and are revoked on their own.
- **`code` requires unrestricted `read`.** New code can read any table, so a narrower token would only look safe. Creating one is refused. With `use-secret` it can also reveal that secret. On a local owner, code runs as your own account and can reach everything you can, so give `code` only to people you trust with the machine.
- **A run needs `use-secret` for each secret it uses**, whoever wrote the code. Today a hosted server lets only an owner run with secrets.
- **A token narrowed to tables learns nothing about other tables.** `schema`, `plan`, `runs`, `diff` and `services` list only what it was given. Errors show type and count without row values. `code`, `changes`, `trace` into other tables, `doctor`, `storage` and system tables such as `logs` are refused.
- **A file is read through its row.** A narrowed token uses a stored file only after it uploaded it or read it from a row, as a plain column. SQL can put any address into a computed column, so files there do not count, and neither does an answer with an unnamed computed column or a `UNION`. The owner remembers the newest 32,768 files per token until it restarts. Then the token reads the row again.
- **Tables are checked after names are resolved**, on the tables a query, trace, subscription or file actually reads. Views and aliases cannot get around it.
- Protected branches stay protected for every token.
- Only a hash is stored. Tokens travel in the `Authorization` header, never in a URL, and never appear in logs.

Existing hosted roles, shares and app tokens are not read by the new version. Before the switch an operator issues new ones with the bootstrap token, which stays valid as `admin`.

### Without a token

`api.sock` needs none and allows everything, because the same account can already read and delete the store's files.

`tl ui` needs none either, and a visitor without one may do everything, as `admin`. That includes sending code, reading and changing secrets and deleting data. Whoever can reach the address therefore has the access of the account that started it. It listens on `127.0.0.1` unless `--host` says otherwise, and the network decides who gets in.

`tl ui --open <preset>` gives visitors less (*new*), such as `--open viewer` for a read-only window. A request that carries a token gets only what the token allows, so apps and pages stay within their lists.

Requests from other websites are refused by comparing the page's address with the one requested. On `0.0.0.0` that is not enough, since a website can point its own name at this machine. `tl ui` will therefore answer only to IP addresses, `localhost`, the machine's own name and names given with `--allow-host` (*new*).

A hosted server always needs a token.

## Apps and views

An app is a page or a program in `tl.toml`. Its lists are its token's permissions. The keys stay as they are, and `write` grants `edit`.

```toml
[app.dashboard]
entry = "views/dashboard.html"

[app.rater]
entry = "apps/rater/app.py"
read = ["pipeline.tlane:clips"]
write = ["pipeline.tlane:votes"]
```

A page needs no process. A program is started with its token in `TL_TOKEN`. A page in `views/` without an entry may read everything the viewer may. It should change nothing, but until pages take entries it may also edit, upload and run as its viewer. It never reaches secrets, tokens or other projects. A page can never do more than the person viewing it.

## Wire format

| Topic | Rule |
| --- | --- |
| Route | `POST /v1/<project>/<operation>` with a JSON body, `POST /v1/projects` and the like for several projects |
| Rows | JSON lines by default. Results also come as Arrow with `Accept: application/vnd.apache.arrow.stream`. The first line names columns and types. Integers beyond 2^53 are sent as text and restored from the type, except inside a map, where they stay text. An answer in Arrow that fails after it started ends early, and the SDK raises `ConnectionLost` without the reason |
| Streams | A final record says whether it completed. A stream that ends without one is an error, never a short result |
| Watching | One connection carries many subscriptions. Each event has a position, and reconnecting resumes after it |
| Uploads | Rows of a hosted edit go straight to storage with a short grant, never through the coordinator. `tl-upload: inline` or `direct` in the answer says which the store takes. A page can only do this when the bucket's CORS rules allow `PUT` from its site and expose `ETag`. A stored file in a row is `{"file": "<descriptor>"}` |
| Media | Links name one file for a short time and reveal no table or path: `GET /v1/<project>/File/<ticket>`, with `Range`, at most 1 MiB per answer |
| Repeats | The SDK sends an idempotency key with every change except `delete`, which it sends once. The owner records it with the commit and answers a repeat with the first result |
| Versions | `/v1` accepts only known request fields. Answers may gain fields, which SDKs ignore. Anything else is `/v2` |
| Connections | Kept alive and shared by calls. Today each request opens its own, which costs extra round trips |

An SDK call costs one round trip on an open connection, except where a file or a hosted edit needs an upload. An actor call whose input is streamed sends each part of it in a request of its own, because a browser cannot send and receive in one.

### Errors

Each SDK has the same types with the same fields: `code`, `message` and, where known, `table`, `column`, `operation` and `run`. `may_have_happened` (`mayHaveHappened` in JavaScript) marks a change or an actor call that was cut off after it was sent.

| Type | HTTP | Meaning |
| --- | --- | --- |
| `DefinitionError`, `SchemaError`, `PlanningError` | 400 | The code, a table's types or the plan is wrong |
| `PermissionDenied` | 403 | Names the missing permission |
| `NotFound` | 404 | |
| `PlanStale` | 409 | Inputs changed since the plan |
| `VersionGone` | 410 | That version's data was removed |
| `RateLimited` | 429 | Says when to retry |
| `ExecutionError` | 500 | A worker or the store failed |
| `ConnectionLost` | — | No answer |

## Languages

```ts
import { connect } from "tensorlane"

const db = connect("https://tl.company.com/demo_rl", { token })
for await (const row of db.sql("SELECT * FROM metrics", { at: "exp/labels" })) console.log(row.score)
const run = await db.run("nightly", { branch: "exp/labels" })
await run.wait()
```

```rust
let db = tl_client::connect("https://tl.company.com/demo_rl").token(token).open().await?;
let mut rows = db.sql("SELECT * FROM metrics").at("exp/labels").rows::<Metric>().await?;
while let Some(row) = rows.next().await { println!("{}", row?.score); }
let mut run = db.run("nightly").branch("exp/labels").start().await?;
run.wait().await?;
```

| | Python | JavaScript/TypeScript | Rust |
| --- | --- | --- | --- |
| Lives in | `py/tensorlane` | `js/` (*new*) | `crates/tl-client` (*new*) |
| Runs in | Python 3.11+, no compiled parts | Browsers and Node 22+, plain modules with type files, no build step | Tokio |
| Row types | Dataclasses from `db.code.types` | Interfaces from `db.code.types` | Structs from `db.code.types`, or any `Deserialize` |
| Arrow | With `pyarrow` installed | With `apache-arrow` installed | Always |

In a browser there is no `api.sock`. Everything else is the same. The Workbench uses the JavaScript SDK too, so it cannot fall behind.

## Where the code goes

| Crate | Holds | Change to its [imports](crates/README.md) |
| --- | --- | --- |
| `tl-run` | `Caller` gains the token's scope, plain data | none |
| `tl-api` | New `Operation` variants, the permission list, and the pure check "this token allows this operation" | none |
| `tl-coord` | Handlers for the new operations. Checks tables where names are resolved | none |
| `tl-server` | Token storage, the one `authorize` and `execute`, and both encodings, frames and HTTP | none |
| `tl-net` | Frames, unchanged | none |
| `tl-app` | Only starts and stops programs | drops `run`, `net`, `store`, `columns`, `coord`, `server` and `sql` |
| `tl-gateway` | PostgreSQL and metrics endpoints, using the shared token check. Its own table check stays | none |
| `tl-cli` | Commands over frames, `tl api` and the token options | none |
| `tl` | Wires `tl api`, `tl ui --open` and `--allow-host` to the server | none |
| `tl-lang` | Row types for clients. Later also page entries in `[app.<name>]` | none |
| `tl-owner`, `tl-history`, `tl-store`, `tl-assign` | Record an idempotency key in the same transaction as the run or edit | none |
| `tl-columns` | Reads integers beyond 2^53, `NaN` and infinities that an edit sends as text | none |
| `tl-repo` | Whether the project ran a commit, for `commit=` and `code` | none |
| `tl-node` | Streams values into and out of actors. Later also runs a hosted project's app programs | none |
| `tl-client` (*new*) | The Rust SDK over HTTP | `core`, `run`, `api` |

- `tl-client` never imports an engine crate, and no engine crate imports it. `rs-worker` stays independent of both, so writing a Rust operation never pulls in the client.
- No crate gains an import except the new one, which `scripts/dag.py` must list. It compares imports exactly, so the ones `tl-app` loses are removed there too.
- Checking tables in `tl-coord` replaces the separate SQL check in `tl-app`. The one in `tl-gateway` stays as an early answer in PostgreSQL's terms.

## Coverage

### `tl` commands

| Command | SDK |
| --- | --- |
| `plan`, `run`, `retry`, `status`, `wait`, `cancel` | [Runs](#runs) |
| `sql`, `schema`, `watch`, hidden `edit` | [Data](#data) |
| `log`, `diff`, `branch`, `reset`, `pin`, hidden `__tag` and `__untag` | [Versions](#versions) |
| `gc`, `doctor`, `secret`, `auth`, `store`, `app` | [Project](#project) |
| `api` | `tl.connect` runs it for a folder or a login |
| `check`, `fmt`, `lsp`, hidden `__editor` | [Code](#code) for the results, `tl` for writing files |
| `ui` | `server.screen` for `tabs`, `state` and `show`, `tl` for starting it |
| hidden `__actor` | [Actors and services](#actors-and-services) |
| `init`, `server`, `node`, `fetch`, `pull`, `push`, hidden `__host` and `__scratch` | [Left to `tl`](#left-to-the-tl-command) |

### Operations with no call of their own

| Operation | Why |
| --- | --- |
| `Cancel` | Ends a stream. Over HTTP, closing the request does that |
| `Delegate`, `Receive`, `Tracked`, `Track`, `Pull`, `Offer`, `Import`, `ExportSource`, `Promote`, `Federated`, `StageSource` | Steps between two `tl` processes, which carry payloads HTTP must not |
| `StepDown` | A new `tl` build asking an idle owner to leave |
| `Ui`, `App` | Start listeners for one `tl` session. `App` goes away with the app API |

### Workbench routes

| Route | Call |
| --- | --- |
| `state` | `db.log`, `db.branches`, `db.resources`, `db.runs.latest` and `db.permissions`, sent together, then `db.storage.evicted` |
| `rows`, `sql` | `db.table(t).rows`, `db.sql` |
| `trace`, `schema`, `subscribe` | `db.table(t).trace`, `db.schema`, `db.table(t).watch` |
| `blobs`, `blobs/sign`, `media` | `db.files.put`, `db.files.url`, `db.files.read` |
| `plan`, `plan-fingerprint` | `db.plan_files`, `db.plan_fingerprint` |
| `run`, `continuous` | `db.run` |
| `progress`, `cancel` | `run.status`, `run.cancel` |
| `editor` | `db.code.editor`, `db.code.files` and `db.code.read` |
| `views` | `db.apps.views` and `db.code.read` |
| `history`, `changes` | `db.log`, `db.changes` |
| `branches`, `branch` | `db.branches`, `db.branch(name)` |
| `pins`, `pin`, `unpin` | `db.pins`, `db.pin`, `db.unpin` |
| `online`, `online/<name>/scale`, `online/<name>/drain` | `db.services`, `db.service(name)` |
| `workers`, `telemetry` | `db.resources`, `db.telemetry` |
| `storage`, `evicted` | `db.storage.usage`, `db.storage.evicted` |
| `gc`, `gc-policy`, `gc-policy-set` | `db.storage.collect`, `.policy`, `.set_policy` |
| `apps`, `app/start`, `app/stop`, `app/status` | `db.apps.list`, `.start`, `.stop`, `.status` |
| `apps/token`, `sql-token` | `db.tokens.create` |
| `remove`, `/projects/remove` | `db.delete` |
| `/projects`, `/projects/search`, now `/v1/projects`, `/v1/projects/search` | `server.projects`, `server.search` |
| `/projects/deps`, `/projects/impact`, now `/v1/projects/dependencies`, `/v1/projects/impact` | `server.dependencies`, `server.impact` |
| `/screen/*` | `server.screen` |

## Acceptance

- **Full from the start.** An SDK is released when every call on this page passes in it. None ships with a part of the list.
- **One suite.** The same cases, stored as requests and expected answers, run through Python, Node, a real browser and Rust, each against a local owner and a hosted server.
- **Nothing forgotten.** A check fails when an `Operation`, command or route is missing from [coverage](#coverage), or a call is missing in one SDK.
- **Permissions.** Every operation is tried with a token that lacks only its permission. Every kind of limited `admin` token is refused the management of tokens. Reads outside the allowed tables are tried through SQL, views, traces, subscriptions, files, errors and logs.
- **Failures.** Lost answers, repeated changes, owner exit and restart, a revoked token on an open stream, and a stream cut in the middle.
- **Speed.** Calls keep the [round-trip and request limits](requirements.md#performance) at 0 and 200 ms delay. A cached run through an SDK still makes no storage request. Counters confirm no internal calls or repeated encoding.
- **Boundaries.** `scripts/dag.py` passes with the imports above.

## Order of work

1. The shared HTTP layer and the new operations, with the Workbench moved onto them.
2. Tokens. The app API and the old roles go away in the same change.
3. All three SDKs against the one suite, then apps and views as one thing.

Each step removes what it replaces. No old and new version runs side by side.

## Later

- **Code from outside Git.** Sending a folder or a map of files with a run, from a notebook or a page. Until then `tl run` sends uncommitted changes.
- **Transfers from an SDK.** `fetch`, `pull` and `push` stay with `tl`.
- **Edits as Arrow.** Results come as Arrow, edits are sent as JSON lines.
- **Tokens for one commit or an organization**, and tokens that create weaker ones. A table can be shared with `--allow read=<table>`, but not at one fixed commit.
