# Tensorlane for JavaScript and TypeScript

The client for a project, in browsers and Node 22 or later. It has no dependencies and no build step. [index.d.ts](index.d.ts) types every call. The [Python](../python/README.md) and [Rust](../rust/README.md) clients have the same calls.

```sh
npm install ./sdks/js
npm install apache-arrow   # only for `.arrow()`
```

```js
import { connect } from 'tensorlane'

const db = connect('https://tl.company.com/demo', { token: 'tl_…' })
for await (const row of db.sql('SELECT * FROM metrics WHERE score > ?', [0.5])) console.log(row.score)
await (await db.run('nightly')).wait()
```

A custom view of the Workbench loads the same client as a script, which already knows its project and branch:

```html
<script src="/tl.js"></script>
<script>tl.connect().sql('SELECT 1 AS one').all().then(console.log)</script>
```

`tl.connect({ branch, commit })` opens another version of that project. A view may use only the operations that the Workbench passes on, so sharing is not among them.

## Connect

`connect(address?, { token, branch, commit, project, ca })`

| Address | Opens |
| --- | --- |
| none | `TL_URL`, or else this folder in Node and this page's project in a browser |
| `'https://host/project'` | a project of a server |
| `'.'`, `'../demo'` (Node) | a folder on this computer; its owner is started when none runs |
| `'cluster:project'` (Node) | a project of a login that `tl auth` saved |
| `'unix:/path/api.sock'` (Node) | a socket, with `project` |

In Node, `TL_TOKEN`, `TL_PROJECT` and `TL_BRANCH` are defaults. `branch` is used by every call that names none, and `commit` by every read without `at`. `db.on('exp/x')` is the same project on another branch.

A token is sent only over `https://`, to a socket or to this computer (`localhost`, `127.0.0.1` and `[::1]`). Any other `http://` address with a token is refused before anything is sent.

## Every call

Answers keep the field names of the API, so they are in snake_case. Integers beyond 2^53 are `bigint`. `at` is a branch, a tag or a commit.

| Part | Calls |
| --- | --- |
| Read | `db.sql(statement, params, { at })`, `db.inspect(statement, { commit })`, `db.schema({ at })`, `db.snapshotTables(commit, { after })`. Rows: `for await`, or `.all()`, `.first()`, `.batches()`, `.arrow()` |
| `db.table('a.tlane:x')` | `rows({ where, params, sort, columns, after, limit, at })`, `append`, `upsert`, `delete`, `edit(action, rows)`, `trace(row, { column, at })`, `watch({ since })` |
| `db.files` | `put(data, { ttlS })`, `url(file, { ttlS })`, `read(file, { start, end })`, `blob(file)` |
| Run | `db.plan(target)`, `db.run(target, { commit, branch, message, plan, tryRows, continuous })`, `db.planFiles()`, `db.planFingerprint()` |
| `db.runs` | `get(run)`, `latest()`, `of(info)`, `wait(run, { timeoutMs })`, `cancel(run)`, `retry(run, { onlyErrors, filter, workers })`, `failed({ after, prefix })` |
| A run | `id`, `info`, `status()`, `watch()`, `wait({ timeoutMs })`, `cancel()`, `retry()`, `errors()`, `logs()` |
| `db.actor('a.tlane:echo', { at, commit })` | `call(method, ...args)`, `stream(method, ...args)`, `method(method, args, { named })`: `result()`, `stream()`; `close()` |
| Versions | `db.log()`, `db.diff(before, after)`, `db.changes(before, after)`, `db.branches({ compare })`, `db.branch(name)`: `delete()`, `reset(to)`, `fastForward(to)` |
| Tags and pins | `db.tags({ after })`, `db.tag(name, run)`, `db.untag(name)`, `db.changeTag(name, commit, change)`, `db.pins()`, `db.pin(what, { at })`, `db.unpin(id)` |
| Sharing | `db.share(table, { at, columns, filter })`, `db.revokeShare(id)`, `db.fetch`, `db.pull` and `db.push(remote, url, branch, { slice })`, `db.migrateRefs('object' \| 'postgres')` |
| `db.code` | `files()`, `read(path)`, `check()`, `format(path)`, `types(language)`, `editor(requests)`, `ask(method, path, params)`, each with `{ at }` |
| `db.apps` | `list()`, `views()`, `start(name)`, `stop(name)`, `status(name)` |
| `db.storage` | `usage()`, `evicted({ at })`, `collect({ dryRun, mode })`, `candidates()`, `policy()`, `setPolicy(policy)` |
| `db.secrets` | `list()`, `get(name)`, `set(name, value)`, `remove(name)` |
| `db.tokens` | `list()`, `create(name, { preset, allow, branches, expires, limits })`, `revoke(token)` |
| Operate | `db.health()`, `db.resources()`, `db.doctor()`, `db.telemetry()`, `db.permissions()`, `db.services()`, `db.service(name)`: `scale(replicas)`, `drain()`; `db.delete({ confirm, preview })` |
| `server(address, { token })`, `anonymous(address)` | `projects()`, `project(name)`, `search(query)`, `dependencies()`, `impact(project)`, `screen`: `tabs()`, `state()`, `show(target)`, `window(route, body)` |

## Errors

Every error is a `TensorlaneError`: `DefinitionError`, `SchemaError`, `PlanningError`, `PermissionDenied`, `NotFound`, `PlanStale`, `VersionGone`, `RateLimited` (`retryAfterMs`), `ExecutionError`, `ActorError` and `ConnectionLost`. `mayHaveHappened` marks a change that was cut off before its answer.

## Tests

```sh
node --test sdks/js/tests/parity.js
```

[tests/calls.js](tests/calls.js) holds the cases that need a real project. [tests/node.js](tests/node.js) runs them against the server in its argument.
