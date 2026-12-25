# Tensorlane CLI

## Walkthrough

From the Tensorlane checkout on Linux, put the launcher on your path and prepare an isolated Python worker. Set the environment before starting the host.

```sh
cargo build --locked -p tl
export PATH="$PWD/target/debug:$PATH"
worker="$(mktemp -d)/env"
UV_PROJECT_ENVIRONMENT="$worker" uv sync --locked --project py --no-dev --extra worker --no-editable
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

Run the same graph twice. Expect `4, 8, 12` both times. On the second run, look for a fresh run ID and zero compute leases.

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

## Commands

Run `tl --help` to list commands and `tl <command> --help` for flags. Use `--json` for machine-readable results.

- [Prepare a project](#repository-tools) with `init`, `check`, `fmt` and `lsp`.
- [Run and inspect work](#planning-and-runs) with `plan`, `run`, `status`, `wait`, `cancel`, `retry`, `sql` and `ui`.
- [Manage versions](#history-and-transfers) with `log`, `diff`, `branch`, `reset`, `pin`, `gc`, `fetch`, `pull` and `push`. [Remove a project's data](#local-host) with `store rm`.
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

Run `tl plan quick` or `tl run quick`. A command-line `--cache` replaces the preset’s [cache program](runtime.md#cache-programs).

Store precedence runs from `--store` through `TL_STORE`, local config and user config to `.tensorlane`. Branch precedence is `--branch`, `TL_BRANCH`, preset, local config, project config, user config, then `main`.

The user config is `~/.config/tl/config.toml`. Relative flag and environment paths start in the working directory. Config paths start at the project root, the nearest directory at or above the working directory that holds `tl.toml`. A checkout without `tl.toml` is one project at its Git root. Select a directory for local storage, including [R2 payloads](execution.md#use-r2-for-payloads), or a logged-in alias such as `cluster:audio` for hosted work.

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

### Destination checks

- Resolve the final branch, including presets. Apply `require_clean_git_refs` and mandatory server protections. Protected destinations require clean source, matching locks and clean provenance.
- Hosted jobs cannot read laptop-local stores or `file://` inputs. Push or copy them first.
- Dependencies need at least the destination’s durability. Hosted SQLite with R2 still has local durability. Review cross-region and cross-provider egress before admission.

## Planning and runs

### Local preview

Use `tl plan pipeline.tlane` for terminal targets, `tl plan pipeline.tlane:samples` for one binding or `tl plan pipeline.tlane a b` for several. Inspect the seed, destination, pending work, [persistence](execution.md#which-outputs-survive-a-run), cost and `plan_hash`.

Pass the same inputs and `--plan <hash>` to `tl run` to reject drift before dispatch. `--branch` selects where to publish. `--from` selects the starting snapshot. A divergent version of a selected editable input at the destination causes `PlanStale`.

An existing destination supplies the default seed and the parent on success. A new branch starts empty unless given a seed, which then becomes its parent.

### Try new code on a few rows

`tl run pipeline.tlane:samples --try 50` runs the checkout’s code on the first 50 rows of each named table without touching the branch. It sends the [cache program](runtime.md#cache-programs) `KEEP pipeline.tlane:samples; REFRESH pipeline.tlane:samples WHERE _pos < 50`, seeded by the branch head, and publishes to `try/<branch>` or to the `try/` branch given with `--branch`. Any other branch is rejected, so a try never replaces a branch named for something else. KEEP maps the changed code onto the head’s results, so other rows keep them. A changed upstream operation still recomputes every row it feeds. A try first plans the same seed and program against the branch, then deletes the previous try branch and runs, so its parent is again the branch head. A rejected try leaves the previous try in place. Shapes that KEEP or a sliced REFRESH cannot select, such as reductions, SQL and loops, fail while planning. `--try` rejects presets, whole files, `--from`, `--cache` and `--plan`. Read the result with `tl sql 'SELECT * FROM "try/main"."pipeline.tlane:samples"'` or open `tl ui --branch try/main`. The Workbench **Try** action does the same and works only from the branch head.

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

With a logged-in alias, [track a version, make an offline copy or publish to a destination](architecture.md#multi-store-dependencies).

```sh
tl fetch default:demo exp/hosted
tl sql 'SELECT value FROM "default:demo/exp/hosted"."flow.tlane:input" ORDER BY value'
tl pull default:demo exp/hosted --slice 'SELECT value FROM "flow.tlane:input" WHERE value < 0'
tl pull default:demo exp/hosted
tl push default:demo/exp/hosted --to default:demo --branch staging
```

A slice has its own commit ID. Use that ID as the SQL qualifier. After a full pull, the original qualifier works offline.

To copy to a second store, use `tl push default:demo/exp/hosted --to other:archive --branch stage`. For two hosted projects on one server select the source with `--store`. Fetch the destination generation before advancing an existing import. A transfer alone cannot establish clean execution provenance.

Protect valuable results with `tl pin pipeline.tlane:samples --ref main`. Inspect `tl pin ls --json` and choose a unique ID to unpin. Start with `tl gc --dry-run` before changing [retention](runtime.md#reclamation) or store-level `gc_pricing` via `tl gc --config set` (which drives both write-time `auto` persistence and GC break-even eviction, with optional per-worker or per-profile overrides under `gc_pricing.workers`). An explicit drop can invalidate a tip.

### SDK

Open a project or table with [`tl.open`](../py/tensorlane/__init__.py). Use `iter_sql` to stream large results. Edit only external tables. Read `_id` before updating a row and supply every declared field. For blobs supply bytes or a `pathlib.Path`. Hosted edits require an authorized owner, an unprotected branch and a trusted node.

Actor methods return futures in submission order. Awaiting a reply with a timeout leaves the call active. See [actor recovery](runtime.md#actors-and-loops).

## Services

### Local host

The first store command can start a private host. It inherits worker and storage settings at startup. Finish active work and let the host exit before changing its environment. Treat the store directory as primary data. Removing it can destroy history even with remote payloads.

`tl store rm` deletes the project's Tensorlane data: catalog, refs, runs, commits, payloads, logs and value indexes. Git, sources and secrets stay. It first shows the bytes, runs, branches and commits, then asks for the project's folder name or takes `--yes <name>`. It asks an idle owner to stop and refuses while runs are active, naming them. It refuses while another project in the same parent directory pins this one, unless `--force`. The next command creates a new store.

### Private development server

Keep server state and the config outside the pipeline repository. This loopback `server.toml` selects SQLite and local durability.

```toml
root = "./tl-state"
listen = "127.0.0.1:7750"

[project.audio]
org = "default"
durability = "local"

[worker.preview]
labels = ["cpu"]
```

Run `tl server --config server.toml` from that directory. Protect the bootstrap token. In another terminal, log in and join a worker. Loopback uses the pinned identity in the bootstrap file.

```sh
tl auth --name cluster login http://127.0.0.1:7750 --token-file tl-state/bootstrap.token
tl auth --name cluster token create --role node | tl node --join-token-file -
```

From the pipeline checkout, try `tl doctor --store cluster:audio` and `tl run pipeline.tlane --store cluster:audio --branch exp/preview`. Give [R2 credentials](execution.md#use-r2-for-payloads) only to the server.

### Server and node

For network access, set `tls_cert`, `tls_key` and the HTTPS origin `public_url`. Use `--ca` for a private trust root. Keep private keys and owner tokens in server-owned files with mode 0600. Use a separate alias per project. Run only trusted projects on a node. Native code has the worker account’s filesystem permissions.

Set `TL_PEER_ADDR` to the reachable node address or `TL_PEER_RELAY=1` for outbound relay. Adjust capacity with `tl node --scale ops=2`. Use `tl node --drain` before shutdown.

For named buckets, select `bucket = "recordings"` under the project and declare the provider, name, region and private credential file in `[bucket.recordings]`. Keep the location stable across migration, backup and restore.

### Administration

Pipe values into `tl secret set NAME`. A trailing newline is significant. Rotate by setting again. Start a new actor lifetime after rotation. Release declared secrets only to trusted code and workers.

Keep the wrapping key outside both checkout and store. Set `TL_KEK_FILE` to a private file containing exactly 32 random bytes or use `TL_KEK_KEYRING` with Linux Secret Service. Keep an independent recovery copy.

Treat role tokens as credentials. A node token permits joining only. Logout removes a local alias. A table share grants read access to a fixed commit. Use `tl auth share <table> --revoke` to withdraw access. Revocation cannot recall authorized offline copies.

### Backup and restore

Follow the [recovery plan](storage.md#recovery-and-migration). Stop the owner. Keep the key and archive outside the state directory. Run `tl server --config server.toml` once with the relevant setting, then remove the backup section before normal startup.

| Task | Setting | Required check |
| --- | --- | --- |
| Export | `[backup]` with `export = "/mnt/backups/team.tlb"` | Use a fresh path. Record the verified watermark and retain the original bucket. |
| Independent copy | `[backup.copy]` with `export` and a separate `bucket` | Verify all required generations in the second location. |
| Restore | `[backup]` with `restore = "/mnt/backups/team.tlb"` | Fence the old owner. Use an absent private root with matching project, organization, keys and bucket. Verify the watermark and rotate credentials. |
| Expire | `[backup]` with `expire = "/mnt/backups/team.tlb"` | Keep the original file until expiry completes. Preserve a newer verified recovery point. |

For SQLite restore use `durability = "local"` and omit `[postgres]` and `token_file`. After interrupted export keep the private staging file intact and retry the same export.

### Fieldgraph import

For source-only v5 history, stop readers, writers and GC. Preserve the catalog, Git and immutable files. Use a fresh private destination. Match the project, sequence, every head and tag in `[legacy]` before running `tl server --config import.toml`. See the [cutover fixture](../crates/tl/tests/host/legacy.rs).

Keep source files mounted. The SQL aliases are in `legacy.json`. Decide on rollback **before the first normal open**, including SQL. Until then rerun with `rollback = true` in `[legacy]`. After opening, reverse migration is unavailable.

### Workbench

Run `tl ui --port 0` and open the printed URL. Select a commit in History to inspect its graph, source, rows and lineage. Return to the branch head before starting work. Use `tl sql --format ndjson` for complete results beyond a preview.

To switch between projects in one window, run `tl ui --scan ~/work --port 0`. The scan lists every folder with a `tl.toml` below the directory, skipping hidden, `target` and `node_modules` folders, within a fixed depth and count. Each project uses the store and branch a command in its folder would select, so `--store` and `TL_STORE` are rejected. Each store has exactly one owner. Opening a project attaches to the live owner of its store, as `tl` commands do, and shows runs started elsewhere live. Only when no owner is live does `tl ui` become the owner, keeping it until `tl ui` stops, and `tl` commands in that project then connect to it. When an attached owner exits, the next request attaches to its successor or becomes the owner. Listing never creates or changes a store. A hosted server lists only the projects the signed-in token may read. Open `/?projects`, or **All projects** in the project switcher, for an overview of every listed project with its last run, head age, storage and folder grouping. **Check** plans one project's checkout on demand. The search box there finds tables, columns and operations across projects, in the source of each project's head commit.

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
tl app run rater --port 8080                  # open http://127.0.0.1:8081
tl app run rater --port 8080 --host 0.0.0.0   # other machines can open port 8081 too
```

The app listens on the port after `--port`. It reaches the project through a socket in the store, which only this account can open. `--host` sets where the app listens, `127.0.0.1` by default. With any other address, everyone who can reach it can open the app and use what it was granted, unless the app asks for a login.

`tl app run` starts `entry` with `HOST` and `PORT` to listen on, and `TL_URL`, `TL_TOKEN`, `TL_PROJECT` and `TL_BRANCH` to reach the project, which `tl.connect()` reads by itself. An app that ignores `HOST` is not affected by `--host`.

An app shares the store's owner with `tl ui` and other `tl` commands, so they run side by side and start in any order. When the owner exits, the app connects to its successor or starts a private host, and keeps its address and token. The token stops working when the app stops.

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
| `--errors`, `--logs`, `--history`, `--fleet`, `--storage`, `--projects` | That page |

`--run <id>`, `latest` or `local` and `--branch` select what is shown. `--project` selects a project of a scan; without it the target file's or working directory's project is used, else the tab's. Shown lines are marked until the next click.

With one person connected nothing has to be named. Otherwise each person sets a name under **Connect agent** in the top bar, which gives the command to run once, such as `tl ui link anna`. All tabs of that person's browser are then theirs, and `state` and `show` use the one used last. `--as NAME`, `--all` for everyone, `--tab ID` or `TL_UI_AS` override the link, and `tl ui link --all` links everyone. When it is unclear who is meant, the command lists the people and changes nothing. From another machine pass `--url http://host:port`, or save it with `tl ui link anna --url …`. When no tab is open, `show` prints a link that opens its target. Hosted servers and the VS Code Workbench do not support these commands.
