# Tensorlane CLI

## Walkthrough

From the Tensorlane checkout on Linux, put the launcher on your path and prepare an isolated Python worker before running pipelines.

```sh
cargo build --locked -p tl
export PATH="$PWD/target/debug:$PATH"
worker="$(mktemp -d)/env"
UV_PROJECT_ENVIRONMENT="$worker" uv sync --locked --project sdks/python --no-dev --extra worker --no-editable
export TL_WORKER_PYTHON="$worker/bin/python"
```

### Initialize a project

Choose a fresh location outside any existing Git checkout. Inside a repository, `tl init <dir>` creates the project in that directory and preserves existing files. The directory holding `tl.toml` is the project root, so one repository can hold several projects, each with its own files, lock and store. From inside an existing project, `tl init` finishes that project. A project never contains another: `tl init` and `tl check` reject a `tl.toml` below another project's `tl.toml` and name both files.

```sh
tl init my_project
cd my_project
tl check --codegen
tl fmt --check
tl plan pipeline.tlane:samples
```

Run the same graph twice. Expect `4, 8, 12` both times. On the second run, look for a fresh run ID and zero worker dispatches.

```sh
cat > leaf.py <<'PYTHON'
def double(x: int) -> int:
    return x * 2
PYTHON
cat > example.tlane <<'TLANE'
from "leaf.py" import double
let raw = [1, 2, 3]
let first = double(raw.value)
let answer = double(first.value)
TLANE
tl check --codegen --update-lock
tl --json --locked run example.tlane:answer
tl --json --locked run example.tlane:answer
tl --json sql 'SELECT value FROM "example.tlane:answer" ORDER BY _pos'
```

### Standalone Rust workers

Build with `cargo build --locked -p tl -p rs-worker`. Keep `librs_worker.rlib` and `deps/` beside `tl` or set `TL_RS_WORKER_RLIB` to the matching library. Check the setup with `python3 -IB crates/tl/tests/host/rust.py target/debug/tl`.

Only the machine that compiles needs this setup, `rustc` and, for packages, `cargo`. A local run or a host with `compute = true` precompiles each Rust operation once per target (`<arch>-<os>[-gnu|-musl]`) and caches the immutable executable in the store under `builds/rust/<target>/<key>`. Workers download and run it without `rustc`, `cargo` or `librs_worker.rlib`. When the host cannot build for a worker's target, such as a macOS host with Linux workers, one matching worker with `rustc` compiles it once and publishes it for the rest of the cluster. A server with `compute = false` never runs `rustc`, `cargo` or a project's build scripts.

## Commands

Run `tl --help` to list commands and `tl <command> --help` for flags. Use `--json` for machine-readable results.

- [Prepare a project](#repository-tools) with `init`, `check`, `fmt` and `lsp`.
- [Run and inspect work](#planning-and-runs) with `plan`, `run`, `status`, `wait`, `cancel`, `retry`, `sql` and `ui`.
- [Manage versions](#history-and-transfers) with `log`, `diff`, `branch`, `reset`, `pin`, `gc`, `fetch`, `pull`, `push` and `share`. [Remove a project's data](#local-store) with `store rm`.
- [Run an app](#apps) with `app`.
- [Operate a service](#services) with `server`, `node`, `auth`, `secret` and `doctor`.

## Repository tools

`tl check` validates the visible project offline. Use `--deny-warnings` in CI, `--allow <code>` for selected warnings and `--codegen` to update generated records. `tl fmt --check` reports formatting drift without writing. `tl lsp` uses stdio. See [editor setup](../editors/README.md).

## Configuration

Track shared settings and presets in `tl.toml`. Keep `tl.local.toml`, credentials and `.tensorlane/` out of Git.

```toml
[run.quick]
targets = ["pipeline.tlane:samples"]
branch = "experiment"
cache = "REFRESH pipeline.tlane:samples WHERE _pos = 1"
```

Run `tl plan quick` or `tl run quick`. A command-line `--cache` replaces the preset's [cache program](storage.md#cache-checks).

Store precedence runs from `--store` through `TL_STORE`, local config and user config to `.tensorlane`. Branch precedence is `--branch`, `TL_BRANCH`, preset, local config, project config, user config, then `main`. Server and token precedence follow `--server` / `TL_SERVER` and `TL_AUTH_TOKEN` over saved login profiles.

The user config is `~/.config/tl/config.toml`. Relative flag and environment paths start in the working directory. Config paths start at the project root, the nearest directory at or above the working directory that holds `tl.toml`. A checkout without `tl.toml` is one project at its Git root. Select a directory for local storage, including [R2 payloads](#r2-payloads), or a logged-in alias such as `cluster:audio` for hosted work.

### Dependencies

Pin shared sources in `tl.toml` and import them with `import "@audio_prep/pipeline.tlane" as prep`.

```toml
[deps]
audio_prep = { git = "https://github.com/opentalk-org/audio_prep", rev = "v2.1.0", store = true }
```

Refresh `tl.lock` deliberately with `tl check --update-lock`. The lock also records a root ID for each `external` declaration. Renaming or moving a declaration keeps its ID when the editor rename updates the lock, or when exactly one declaration with the same schema disappears as another appears; otherwise the new declaration starts empty. Use `--locked` for reproducible checks and runs. A required store must supply the matching clean data revision. Pull it before going offline.

A pinned project may live in a subdirectory of its repository. Name the directory with `path`: its `tl.toml` and `tl.lock` are read from there, and it counts as behind only for commits that touch that directory.

```toml
[deps]
prep = { git = "https://github.com/opentalk-org/pipelines", rev = "v2.1.0", path = "pipelines/prep" }
```

Share a directory of the same repository with `path` alone and import it the same way, `from "@audio/dsp.py" import resample`.

```toml
[deps]
audio = { path = "../../libs/audio" }
```

The path starts at the project root and must name a directory of the same Git repository outside the project, without crossing a symbolic link. Every snapshot carries the mounted files under `@audio/`, so the mount needs no lock entry, and an uncommitted edit under it makes the run dirty. A mounted directory cannot declare dependencies of its own; declare them in the project that mounts it. A project captures only its own directory and its mounts, so `tl check` rejects a `Cargo.toml` or `pyproject.toml` that inherits from a workspace above the project root.

For local development, set `audio_prep = { path = "../audio_prep" }` under `[deps.override]` in `tl.local.toml`. Remove overrides before locked checks, hosted submission or push.

### System packages

Pin libraries and tools outside Python and Rust, such as FFmpeg, with [pixi](https://pixi.sh): keep `pixi.toml` and the `pixi.lock` made from it in the project root. A `[system]` section is optional and these are its defaults:

```toml
[system]
lockfile = "pixi.lock"
environment = "default"
```

- `tl check --update-lock` runs `pixi lock` and pins `pixi.toml` and `pixi.lock` in `tl.lock`. Other checks read both files offline without pixi.
- The locked conda and PyPI packages and the environment name enter every operation's `op_hash`. Comments and formatting in the lock do not.
- Workers install the environment once with `pixi install --locked` into `~/.cache/tensorlane/sys/<digest>/`. They put its `<prefix>/bin` first in the worker `PATH` and set `PKG_CONFIG_PATH=<prefix>/lib/pkgconfig` for Rust builds. Set `TL_PIXI` to use a pixi outside `PATH` for installation.
- `tl doctor` reports whether pixi is available and warns if it is missing while the project has a `pixi.toml` or `pixi.lock`.

### Destination checks

- Resolve the final branch, including presets. Apply `require_clean_git_refs` and mandatory server protections. Protected destinations require clean source, matching locks and clean provenance.
- Hosted jobs cannot read laptop-local stores or `file://` inputs. Push or copy them first.
- Dependencies need at least the destination’s durability (local disk stores have local durability; cloud object stores with `ObjectRefs` or `PostgresRefs` provide durable remote storage). Review cross-region and cross-provider egress before admission.

## Planning and runs

### Local preview

Use `tl plan pipeline.tlane` for terminal targets, `tl plan pipeline.tlane:samples` for one binding or `tl plan pipeline.tlane a b` for several. Inspect the seed, destination, pending work, [persistence](language.md#persistence-temp-auto-store-and-disk), cost and `plan_hash`.

Pass the same inputs and `--plan <hash>` to `tl run` to reject drift before dispatch. `--branch` selects where to publish. `--from` selects the starting snapshot. A divergent version of a selected editable input at the destination causes `PlanStale`.

An existing destination supplies the default seed and the parent on success. A new branch starts empty unless given a seed, which then becomes its parent.

### Try new code on a few rows

`tl run pipeline.tlane:samples --try 50` runs the checkout's code on the first 50 rows of each named table without touching the branch. It sends the [cache program](storage.md#cache-checks) `KEEP pipeline.tlane:samples; REFRESH pipeline.tlane:samples WHERE _pos < 50`, seeded by the branch head, and publishes to `try/<branch>` or to the `try/` branch given with `--branch`. Any other branch is rejected, so a try never replaces a branch named for something else. KEEP maps the changed code onto the head’s results, so other rows keep them. A changed upstream operation still recomputes every row it feeds. A try first plans the same seed and program against the branch, then deletes the previous try branch and runs, so its parent is again the branch head. A rejected try leaves the previous try in place. Shapes that KEEP or a sliced REFRESH cannot select, such as reductions, SQL and loops, fail while planning. `--try` rejects presets, whole files, `--from`, `--cache` and `--plan`. Read the result with `tl sql 'SELECT * FROM "try/main"."pipeline.tlane:samples"'` or open `tl ui --branch try/main`. The Workbench **Try** action does the same and works only from the branch head.

### Watch a run

```sh
tl run pipeline.tlane:samples --detach
tl status -w --workers
tl wait --timeout 20s
tl status --errors --group-by op --json
```

Pass a run ID to follow the same submission while other runs start. Detaching or timing out leaves the job active. Use `tl cancel <run_id>` to request cancellation. Watch with `--json` for one snapshot per line.

`tl wait` exits with 0 for success, 1 for failure, publication conflict or cancellation, 2 for timeout and 3 for partial success. Only success advances the branch.

Inspect `SELECT job, op, _id, message FROM errors`. Resolve the cause and retry the archived inputs with `tl retry --only-errors --workers 2`. Use `--filter "message LIKE '%OSError%'"` to narrow the selection. Unselected failures remain pending. Start a new run for changed code or data.

### Local SQL

Use read-only `SELECT` or `EXPLAIN`. Supply parameters as JSON. Choose `--format table`, `csv` or `ndjson`. Join versions on a stable key. Querying an intermediate that `auto` persistence dropped reports an error suggesting adding `store` or running that binding directly.

```sql
SELECT m.id, m.score, e.score AS experiment
FROM "main"."flow.tlane:items" m
JOIN "flow.tlane:items" FOR VERSION AS OF 'exp/v2' e ON m.id = e.id
```

See the [system tables](requirements.md#sql) for job and operation details. Workers record each assignment's stdout and stderr in `logs` by default, bounded per assignment. In assignments that declare secrets, every exact secret value is replaced by `[secret]`; a transformed value is not caught. Logs may contain private data. Start a node with `TL_WORKER_LOGS=nosecrets` to leave secret-bearing assignments out, or `TL_WORKER_LOGS=0` to record no logs.

## History and transfers

Use `tl log -n 5` for parent history and `tl diff main..experiment` for changed code, outputs and metrics. `tl reset <commit> --branch dev` moves to a retained ancestor. `tl branch main --fast-forward dev` moves `main` to the head of `dev` or to a given commit, only when the current head of `main` is its ancestor. On a [protected destination](#destination-checks) the new head needs a clean Git revision, as for a run. `tl branch -d dev` removes the name. All three leave Git unchanged.

With a logged-in alias, [track a version, make an offline copy or publish to a destination](architecture.md#multi-store-and-sharing).

```sh
tl fetch default:demo exp/hosted
tl sql 'SELECT value FROM "default:demo/exp/hosted"."flow.tlane:input" ORDER BY value'
tl pull default:demo exp/hosted --slice 'SELECT value FROM "flow.tlane:input" WHERE value < 0'
tl pull default:demo exp/hosted
tl push default:demo/exp/hosted --to default:demo --branch staging
tl share pipeline.tlane:samples --ref main --where "public = true"
```

A slice has its own commit ID. Use that ID as the SQL qualifier. After a full pull, the original qualifier works offline. `tl share` materializes a self-contained read-only view under `shared/<share_id>/` (rooted by `refs/shares/<share_id>`) and prints its share ID; revoke with `tl share revoke <share_id>`.

To copy to a second store, use `tl push default:demo/exp/hosted --to other:archive --branch stage`. For two hosted projects on one server select the source with `--store`. Fetch the destination generation before advancing an existing import. A transfer alone cannot establish clean execution provenance.

Protect valuable results with `tl pin pipeline.tlane:samples --ref main`. Inspect `tl pin ls --json` and choose a unique ID to unpin. Start with `tl gc --dry-run` before changing [retention](storage.md#sharing-multi-bucket-and-reclamation) or store-level `gc_pricing` via `tl gc --config set` (which drives both write-time `auto` persistence and GC break-even eviction, with optional per-worker or per-profile overrides under `gc_pricing.workers`). An explicit drop can invalidate a tip.

### SDK

Open a project or table with [`tl.open`](../sdks/python/tensorlane/__init__.py). Use `iter_sql` to stream large results. Edit only external tables. Read `_id` before updating a row and supply every declared field. For blobs supply bytes or a `pathlib.Path`. Hosted edits require an authorized owner, an unprotected branch and a trusted node.

Actor methods return futures in submission order. Awaiting a reply with a timeout leaves the call active. See [actors](language.md#reusable-subgraphs-ops-and-actors).

## Services

### Local store

Local `tl` commands run `tl-engine` directly in-process over lock-free `ObjectRefs` (zero directory locks or socket files inside `.tensorlane/`). If `tl ui` or `tl app` is running for that store, `tl` attaches to `~/.cache/tensorlane/owners/<store_id>.sock` to share live run events; otherwise it executes standalone (or spawns a detached child for `--detach`). For local disk stores, treat `.tensorlane/` as primary data; for R2/S3/GCS stores using `ObjectRefs`, the bucket itself is self-restorable.

`tl store rm` deletes the project's local Tensorlane data: `store.toml`, refs, runs, commits, manifests, packs, blobs, builds, logs and value indexes. Git, sources and secrets stay. It first shows the bytes, runs, branches and commits, then asks for the project's folder name or takes `--yes <name>`. It refuses while runs are active (naming them) or while another project in the same parent directory pins this one, unless `--force`. The next command creates a new store. Use `tl store migrate-refs --to postgres|object` to switch a store between `ObjectRefs` and `PostgresRefs` without rewriting payloads.

### Private development server

Keep server state and the config outside the pipeline repository. This loopback `server.toml` uses `ObjectRefs` on local disk (or an R2/S3/GCS bucket); add `[refs] backend = "postgres"` only when a single branch needs `> 1` commit/s.

```toml
root = "./tl-state"
listen = "127.0.0.1:7750"

[project.audio]
org = "default"
refs = "object"

[worker.preview]
labels = ["cpu"]
```

Run `tl server --config server.toml` from that directory. Protect the bootstrap token. In another terminal, log in and join a peer worker node. Loopback uses the pinned identity in the bootstrap file.

```sh
tl auth --name cluster login http://127.0.0.1:7750 --token-file tl-state/bootstrap.token
tl auth --name cluster token create --role node | tl node --join-token-file -
```

From the pipeline checkout, try `tl doctor --store cluster:audio` and `tl run pipeline.tlane --store cluster:audio --branch exp/preview`. For [R2 payloads](#r2-payloads), issue prefix-scoped auto-refreshing credentials to trusted VPC peers, or give bucket keys only to `tl-server` and enable its stateless edge proxy for untrusted multi-tenant pools.

### R2 payloads

Choose a dedicated bucket and a fresh [store](#configuration) (changing bucket settings does not migrate existing data). Supply credentials through a secret manager before startup to the local process, trusted VPC peers (via prefix-scoped auto-refreshing credentials), or `tl-server` (for untrusted multi-tenant pools):

- Set `TL_R2_ACCOUNT_ID` and `TL_R2_BUCKET` to the account and existing bucket.
- Scope credentials to the project prefix (`TL_R2_ACCESS_KEY_ID`, `TL_R2_SECRET_ACCESS_KEY`, and `TL_R2_SESSION_TOKEN` for temporary credentials). In untrusted multi-tenant deployments, give bucket keys only to `tl-server` and route peer I/O through its stateless edge proxy.
- Keep credentials out of source, arguments, logs, and isolated leaf worker environments.

With `ObjectRefs`, a bucket holding `store.toml`, `refs/`, `commits/`, `manifests/`, `packs/`, `blobs/`, and `git/` is directly self-restorable; see [recovery and migration](storage.md#recovery-and-migration). Before running `tl doctor`, check the selected store location (it may initialize an empty store), verify a write and repeat run with the [walkthrough](#walkthrough), and keep a verified backup before removing any store directory.

### Server and node

For network access, set `tls_cert`, `tls_key` and the HTTPS origin `public_url`. Use `--ca` for a private trust root. Keep private keys and owner tokens in server-owned files with mode 0600. Use a separate alias per project. Run only trusted projects on a node. Native code has the worker account’s filesystem permissions.

Set `TL_PEER_ADDR` to the reachable node address or `TL_PEER_RELAY=1` for outbound relay. On the server, set `relay_listen` to bind the peer relay on a reachable interface and `relay_addr` (`host:port`, non-wildcard) to advertise an external relay address; a loopback relay is not advertised when `public_url` is remote, and multi-project servers reject fixed relay ports and `relay_addr`. Adjust capacity with `tl node --scale ops=2`. Use `tl node --drain` before shutdown.

A joined `tl node` opens the project store directly when matching local disk access or bucket credentials are present, and otherwise falls back to `tl-server`'s `/v1/<project>/objects/` proxy (verifying `store.toml` read-only first). Set `TL_OBJECT_PROXY=1` to always use the server proxy, or `TL_OBJECT_PROXY=0` to require direct storage access. Proxied nodes keep local Rust builds instead of uploading to `builds/*`.

For named buckets, select `bucket = "recordings"` under the project and declare the provider, name, region and private credential file in `[bucket.recordings]`. Keep the location stable across migration, backup and restore.

### Administration

Pipe values into `tl secret set NAME`. A trailing newline is significant. Rotate by setting again. Start a new actor lifetime after rotation. Release declared secrets only to trusted code and workers.

Keep the wrapping key outside both checkout and store. Set `TL_KEK_FILE` to a private file containing exactly 32 random bytes or use `TL_KEK_KEYRING` with Linux Secret Service. Keep an independent recovery copy.

Treat role tokens as credentials. A node token cannot call user APIs; it permits cluster joining and scoped worker object-proxy I/O only (`refs/control/*` is denied; `builds/*`, `refs/tags/*`, `refs/pins/*`, `refs/shares/*`, and store headers are read-only; immutable payloads are create-only; refs require CAS up to 1 MiB and reject branch-head tombstones; `DELETE` is restricted to `refs/peers/*`, `refs/runs/*`, and `inbox/*`; revocation cuts off active proxy transfers within 2 s). Logout removes a local alias. Create scoped table/branch tokens with `tl auth token create --allow read=file.tlane:table` and revoke them with `tl auth token revoke <name|id>`. For cross-bucket sharing, materialize a read-only prefix with `tl share`. Revocation cannot recall authorized offline copies.

### Backup and restore

Follow [recovery and migration](storage.md#recovery-and-migration). Keep the wrapping key and archive outside the state directory. Run `tl server --config server.toml` once with the relevant setting, then remove the backup section before normal startup.

| Task | Setting | Required check |
| --- | --- | --- |
| Export | `[backup]` with `export = "/mnt/backups/team.tlb"` | Use a fresh path. Record the verified watermark and retain the original bucket. |
| Independent copy | `[backup.copy]` with `export` and a separate `bucket` | Verify all required generations in the second location. |
| Restore | `[backup]` with `restore = "/mnt/backups/team.tlb"` | Use an absent private root with matching project, organization, keys and bucket. Verify the watermark and rotate credentials. |
| Expire | `[backup]` with `expire = "/mnt/backups/team.tlb"` | Keep the original file until expiry completes. Preserve a newer verified recovery point. |

After interrupted export keep the private staging file intact and retry the same export.

### Workbench

Run `tl ui --port 0` and open the printed URL. Select a commit in History to inspect its graph, source, rows and lineage. Return to the branch head before starting work. Use `tl sql --format ndjson` for complete results beyond a preview.

To switch between projects in one window, run `tl ui --scan ~/work --port 0`. The scan lists every folder with a `tl.toml` below the directory, skipping hidden, `target` and `node_modules` folders, within a fixed depth and count. Each project uses the store and branch a command in its folder would select, so `--store` and `TL_STORE` are rejected. `tl ui` opens each local project's `tl-engine` handle lazily and listens on `~/.cache/tensorlane/owners/<store_id>.sock` so CLI commands and `tl app` instances attach and share live run events automatically (falling back to lock-free `ObjectRefs` when `tl ui` is stopped). Listing never creates or changes a store. A hosted server lists only the projects the signed-in token may read. Open `/?projects`, or **All projects** in the project switcher, for an overview of every listed project with its last run, head age, storage and folder grouping. **Check** plans one project's checkout on demand. The search box there finds tables, columns and operations across projects, in the source of each project's head commit.

In a scan, Dependencies maps the projects and their [`[deps]`](#dependencies). Each edge shows its pinned revision and is marked behind when the lock is older than the head of an upstream checkout in the scan, or dev while `[deps.override]` replaces it. Click an edge to list the tables it imports, or a project to open it. Impact plans each consumer in the scan against the upstream's checkout, as an override that is never written to disk, and shows what each consumer would recompute. Lineage shows imported tables in an `@alias rev` box; Open jumps to the upstream's run of the pinned commit.

### Apps

An app is a program of your own that reads and writes only what its `[app.<name>]` section in `tl.toml` allows. `tl app list` shows the declared apps.

```toml
[app.rater]
entry = "apps/rater/app.py"
read = ["pipeline.tlane:clips"]
write = ["pipeline.tlane:votes"]
```

```sh
tl app run rater --port 8080                  # open http://127.0.0.1:8080
tl app run rater --port 8080 --host 0.0.0.0   # other machines can open port 8080 too
```

The app listens on the port after `--port`. Locally it reaches the project through `tl-engine` (or `~/.cache/tensorlane/owners/<store_id>.sock` when `tl ui` is active), which only this account can open. `--host` sets where the app listens, `127.0.0.1` by default. With any other address, everyone who can reach it can open the app and use what it was granted, unless the app asks for a login.

`tl app run` starts `entry` with `HOST` and `PORT` to listen on, and `TL_URL`, `TL_TOKEN`, `TL_PROJECT` and `TL_BRANCH` to reach the project, which `tl.connect()` reads by itself. An app that ignores `HOST` is not affected by `--host`.

An app runs side by side with `tl ui` and other `tl` commands in any start order via lock-free `ObjectRefs` and the shared `~/.cache/tensorlane/owners/<store_id>.sock` event socket. The app's scoped token stops working when the app stops.

### See and control open tabs

These commands let an agent or script work on the same screen as a person. They reach every running `tl ui` of this account, open no store, and need no login: anyone who can reach the address can see and control its tabs.

```sh
tl ui tabs                                  # who has which tab open
tl ui state                                 # what is on the screen; --full adds rows and text
tl ui show pipeline.tlane:samples --where "score > 0.3" --sort score --desc
tl ui show ops/audio.py:115-140
```

`tl ui state` reports the project, branch, run, page, selection, highlighted text, open dialog and errors, and what the page holds: a table's filter, sort, hidden columns, visible range, cell and open row; a query and its result; a file's visible lines and problems; the graph's selected card; both runs of a comparison and what changed. A page shown from HTML or `views/` reports its title and text.

`tl ui show` opens its target at once, waits until it has loaded, prints the same description and exits with 1 when it could not. **Back** in the browser returns. A page cannot raise its window.

| Target | Opens |
| --- | --- |
| `file.tlane:table`, `table` | The rows, with `--where`, `--sort`, `--desc` or `--row <_id or _pos>` |
| `table.column` | The rows at that column |
| `operation`, or any target with `--graph` | The graph at that card |
| `path`, `path:115-140` | The file with those lines marked |
| `page.html` | The page, with the client of `views/` pages as `tl`. It must be self-contained; `tl.describe(fn)` adds values to `tl ui state` |
| `--sql "…"` | A new query tab, run on the shown commit |
| `--changes BEFORE AFTER [file, table or operation]` | A comparison of two runs, commits or branches, `latest` or `local` |
| `--app <name>` | A `[app.<name>]` declared in `tl.toml`, started if needed |
| `--errors`, `--logs`, `--history`, `--fleet`, `--storage`, `--projects` | That page (`--fleet` opens the Workers view) |

`--run <id>`, `latest` or `local` and `--branch` select what is shown. `--project` selects a project of a scan; without it the target file's or working directory's project is used, else the tab's. Shown lines are marked until the next click.

With one person connected nothing has to be named. Otherwise each person sets a name under **Connect agent** in the top bar, which gives the command to run once, such as `tl ui link anna`. All tabs of that person's browser are then theirs, and `state` and `show` use the one used last. `--as NAME`, `--all` for everyone, `--tab ID` or `TL_UI_AS` override the link, and `tl ui link --all` links everyone. When it is unclear who is meant, the command lists the people and changes nothing. From another machine pass `--url http://host:port`, or save it with `tl ui link anna --url …`. When no tab is open, `show` prints a link that opens its target. Hosted servers and the VS Code Workbench do not support these commands.
