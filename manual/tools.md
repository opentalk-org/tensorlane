# Tools

This chapter covers the tools around the runtime: the Run IDE (a browser workbench over a store's run history), the VS Code extension for `.tlane`/`.trun`/`.tvar` files, the Tree-sitter grammar and the Neovim plugin built on it, the `fg lsp` language server the editors use, the agent skill in `skills/fieldgraph`, and the GPU node autoscaler script. For the `fg` commands these tools call, see [cli.md](cli.md); for the system tables they read, see [sql.md](sql.md).

## Run IDE

The Run IDE is a local web app for browsing what ran in a store. It lets you read each job's exact code and data, edit and re-run it, explore tables with SQL, manage the cache, and watch workers. It is a Python HTTP server (`tools/run_ide.py`) that opens one project in-process through the `fieldgraph` Python package and serves a single-page front end from `tools/ide/`.

```text
browser: tools/ide/*.js ── Monaco 0.52.2 and elkjs 0.9.3 from cdn.jsdelivr.net
   │  JSON over HTTP, /api/*
   ▼
tools/run_ide.py  (ThreadingHTTPServer; one lock serialises every project call)
   │  fieldgraph: fg.project(name, store=…), project.sql / check_lane / plan_lane /
   │  run_lane / trace / cache.*, fieldgraph.inspect_lane, _native.lsp_query
   ▼
store, opened in local mode inside the IDE process
   fg.jobs (code snapshots), fg.refs, fg.ops, fg.calls, fg.errors, fg.logs,
   fg.tables, fg.nodes, fg.workers, fg.leases, fg.edges, cache summary
   + Python op files read from disk at the paths recorded in each job's .tlane
```

### Starting it

Run it with the Python that has `fieldgraph` installed (the repository's `python/.venv` after `uv sync --project python`):

```sh
python/.venv/bin/python tools/run_ide.py --store ./store --project calls --host 127.0.0.1 --port 8790
```

| Option | Default | Meaning |
|---|---|---|
| `--store` | `$FG_STORE`, else `.fg` | Store directory or URI |
| `--project` | `$FG_PROJECT`, else `default` | Project to open; switchable in the UI |
| `--host` | `127.0.0.1` | Bind address |
| `--port` | `8765` | Bind port |

The server prints `Fieldgraph Run IDE listening on http://<host>:<port>` and serves until interrupted. It takes a few seconds to stop after `SIGTERM` while the embedded runtime shuts down. There is no `--cluster` option: the IDE opens a store directly, never a coordinator. While the IDE runs, its process hosts the store, so other local openers of the same store, such as `fg run` or `fg sql`, dial the IDE's process (see [architecture.md](architecture.md)). Jobs submitted from the IDE run in its process, and its embedded node shows in the Fleet view.

In the dev shell, `dnvr up` starts the IDE as the `ide` process on `$DNVR_ROOT/.dnvr/fg/store`, project `dev`, port 8790; `dnvr logs ide` and `dnvr restart ide` manage it (see [development.md](development.md)).

The browser needs internet access: Monaco loads from `cdn.jsdelivr.net`, and so does ELK unless `/assets/elk.bundled.js` is served. The server serves that file only from a hard-coded path outside the repository (`/home/coder/projects/metrics-viewer/node_modules/elkjs/lib/elk.bundled.js`), so in practice ELK comes from the CDN. Without Monaco, the code tabs fall back to a plain textarea editor with built-in highlighting. Without ELK, the Lineage graph does not render.

### Layout

```text
┌ topbar: project ▾ / branch-or-ref ▾ [⇄ Compare with main]  [Search runs… ⌘K]  ● Live ↻ ▭ ┐
├──┬───────────────┬──────────────────────────────────────────────────────────────────────┤
│1 │ Runs          │ tabs: pipeline.tlane pipeline.trun pipeline.tvar *.py │ All Code      │
│2 │  filter Live  │       Lineage Data Info              [plan] [Reset] [Run] [⋯]        │
│3 │  Sys          ├──────────────────────────────────────────────────────────────────────┤
│4 ├───────────────┤ stage: editor, graph, data grid, cache table, fleet …                 │
│5 │ Outline       ├──────────────────────────────────────────────────────────────────────┤
│  │               │ drawer: Logs  Errors  Calls  Problems                                 │
├──┴───────────────┴──────────────────────────────────────────────────────────────────────┤
│ status bar: job · status   ⊗ errors  ≡ Logs  ⚡ Calls                 tables · ops · cached │
└─────────────────────────────────────────────────────────────────────────────────────────┘
```

The activity bar on the left switches between five views: 1 Data Assets, 2 Runs (the Code view), 3 SQL Console, 4 Cache, 5 Fleet & Workers. Panel sizes are saved in the browser's `localStorage` (`fg_ide_layout_v1`, `fg_side_col`).

### Runs, refs and projects

- **Runs list.** Every job in `fg.jobs`, newest first. Each entry shows a status dot, the job name or id, ref pills (branch, tag or `failed`), a pinned mark and its age. The filter box matches id, name, description, status, targets and defined table names. **Live** keeps only runs whose ops all have their current op key in `fg.ops` and still have cached bytes. **Sys** also shows system jobs (compaction, and jobs without code that target `fg.` tables). Clicking a run selects it. With **Diff Run…** on, clicking a second run diffs the current tab against it.
- **Outline.** The selected run's tables (T), views (V), ops (f), types (τ) and actors (A), each with its line. Clicking an entry jumps to the line; ops open their Python file.
- **Project switcher.** Lists projects found in `fg.tables` names and `fg.jobs` targets, plus **All projects**. Choosing a project reopens the store under that name; **All projects** only removes the job filter.
- **Branch/ref switcher.** Lists Branches, Tags and Failed refs from `fg.refs`, plus **all refs**. It defaults to `main`. Selecting a ref shows only the jobs on its history, found by walking `parent_job` links back from the ref's run, and selects the ref's run. On a ref other than `main`, **⇄ Compare with main** writes a query that joins `"main".<table>` with `"<ref>".<table>` on `_id` (first table, up to six columns) and opens it in the SQL Console.

### Code view

The tabs show the selected job's recorded `pipeline.tlane`, `pipeline.trun` and `pipeline.tvar` (the snapshot stored in `fg.jobs`), plus any Python files you open. View tabs: **All Code** (every recorded file plus the Python source of each reached op, or whole files, with **Copy all**), **Lineage**, **Data**, and **Info** (job id, name, description, status, times, pinned, targets, inputs, options, git commit and dirty hash, host, error).

The editor is Monaco with a Monarch tokenizer and the `fg-lane` language server behind `/api/lsp` (diagnostics, completion, go to definition, formatting, inlay hints).

- **Hover cards.** Hold the pointer still for 400 ms (or press Alt) over a table, column, op, type, value or constant. The card shows its schema or signature, the op's Python snippet and version, and a five-row sample. Its links open Data, SQL or Lineage, pin the cached edge, or jump to the definition.
- **Navigation.** Ctrl/Cmd+click on an op opens its Python file; go to definition works on tables and types.
- **Code lenses.** Every `let t … = { … }` or ``sql` …` `` line carries cache size and column count, **⊞ Data**, **⑂ DAG**, **>_ SQL** and **◇ Pin** / **◈ Unpin**. These lenses are computed in the browser from the cache summary.
- **Inlay hints.** Inferred column and return types; toggled by **⋯ → Inlay Hints**.
- **History decorations.** On an unedited run, op lines carry version badges such as `v3 (+1)`, meaning op version 3 with one older version still holding live data, and cached-row pills.

**Replay and sandbox.** Every tab is editable. An edit makes a draft of that run and triggers a plan of the draft 400 ms later (`/api/sandbox`, mode `plan`). The tab bar then shows `N cached · N recompute · N new`, and the editor marks each line's plan status. **Run** submits the current buffers as a new job on the active branch (mode `run`) and selects that job when it appears. **Reset** discards the draft. **Check (--strict)** in the command palette runs a strict check and lists problems in the drawer. **Export Bundle (.zip)** downloads the three recorded files. Snapshots name Python files by absolute path, so a bundle replays only where those files exist.

**⋯ menu:** Inlay Hints, Pin Run / Unpin (pins the job through the cache API, `kind = "job"`), Tag Run… (adds `refs/tags/<tag>`), Diff Run….

Python tabs show the file as it is on disk now, not as it was when the job ran; the server serves only files that the job's `.tlane` imports.

### Lineage

An ELK layered graph of the run: sources, ops, tables, views and values. Tables have one socket per column. Edges are drawn in three styles: a table row stream, a per-row cell value, and a scalar value. Hovering a node highlights its upstream and downstream lineage. Click a node to jump to its line; Alt+click opens the op's Python source. Drag to pan, scroll to zoom, or use **Fit**, **+** and **−**. While live polling is on, node counters (running, done, cached, rows in, errors, rate) update in place from `/api/live`.

### Data and SQL

The **Data** tab has one pill per table of the run and pages through the selected table 50 rows at a time. Data comes from `fieldgraph.cache.sample_target` on the job's snapshot. Clicking a column header sorts on the server. The filter box filters the loaded page. Columns can be resized, and **Export** saves the loaded rows as CSV or JSON. **SQL** opens an inline console scoped to the run: table names resolve inside the job's snapshot. It has templates for system tables, a history of the last 20 queries, and Ctrl/Cmd+Enter to run. Results stop at 200 rows.

Clicking a cell opens the inspector on the right with **Cell** and **Row** tabs. The Row tab loads the full row through `trace`. The inspector detects each value's format and offers matching viewers:

| Value | Viewers |
|---|---|
| Image (PNG, JPEG, GIF, WebP, AVIF, HEIC, BMP, ICO, TIFF, or an image URL) | Preview with pan and zoom, Info |
| Audio (WAV, MP3, OGG, FLAC, AIFF, M4A) | Waveform player with speed control and scrubbing, Info |
| Video (MP4, WebM, AVI) | Player, Info |
| PDF | Embedded viewer, Info |
| SVG, HTML | Preview in a sandboxed frame, Raw |
| Markdown | Rendered, Raw |
| JSON object / array of objects | Fields or table, JSON |
| Numeric array | Vector view with L2 norm, JSON |
| CSV / TSV text | Table, Raw |
| Other binary | Hex dump of the first 1 KiB, Info |
| Text | Text, Raw |

Blobs and `bytes` cells arrive as media descriptors with a URL under `/api/jobs/<id>/cell`. The server sniffs their MIME type from magic bytes and serves them with HTTP Range support, so audio and video can seek; `download=1` saves the file. Row ids open **Row Provenance Trace**: the row, its `fg.errors` entries and its `fg.logs` lines.

The **SQL Console** view (3) is the same console without the table pills. It runs in the selected job's scope, or against system tables when no job is selected. Its templates query `fg.jobs`, `fg.ops`, `fg.tables`, `fg.refs`, `fg.calls`, `fg.errors` and `fg.logs`.

### Cache manager

The Cache view (4) prices the store's cache with `project.cache.summary` (see [caching.md](caching.md)).

- **Summary strip:** Total Storage (bytes and $/month), Compute Saved, Protected (bytes, pins, reclaimable bytes), Overdue.
- **Mix bar:** table rows and views, derived edges, shared blobs.
- **What-If GC:** a storage price tier (R2 $0.015, S3 $0.023, NVMe $0.10 per GB-month) and a mode: **Overdue**, **Budget**, **>7d** or **>30d**. **Rates** exposes CPU $/hr, GPU $/hr, Max GB, Max $/mo and Days. The view shows what `cache.simulate` would evict and which runs would go cold. **Execute GC** applies it with `cache.gc`.
- **Table:** filters (All, Derived, Sources, Overdue, Protected, Reclaimable), search, and sortable columns (Table / Op, Size, Storage, Compute / $, Break-Even, Idle, Keep, Status). Groups expand to their edges. Actions are **Pin** / **Unpin** and **Drop**, which asks for confirmation.

### Fleet and live workers

The Fleet view (5) shows `fg.nodes` (host, CPU, memory, budget, version, start time, liveness) and `fg.workers` grouped by worker. Active jobs appear as cards with **Code**, **Graph** and **Cancel**. **Edge Backpressure** is a table of `fg.edges` for the watched jobs (rows in, queued, read, starved, saturated and blocked seconds). Live polling (**● Live** in the top bar) fetches `/api/live` every 1.5 s while a job runs and every 6 s otherwise. It refreshes the run list when job statuses change, the Lineage counters, and the error count in the status bar.

### Data assets

The Data Assets view (1) is store-wide: every table and view defined by any of the last 200 jobs with code, merged by short name, listed with rows, size and error counts. An asset has four tabs:

- **Overview:** live column coverage (non-null counts by SQL on the latest job, the producing op and its versions); active errors grouped by op and message, from the latest job only; upstream producers; downstream consumers; run history with rows in, out, cached and failed.
- **Recipe:** one pruned `.tlane` holding the asset's namespace, the imports it uses, the types it references and the transitive `let` blocks it depends on, with the Python source of each op and inline version and cache pills.
- **Lineage:** the graph of the asset's latest job.
- **Data:** the explorer on the asset's latest job.

Asset lineage comes from the parsed snapshots plus regex matching of `let` blocks, so unusual formatting can hide an edge.

### Drawer, command palette and keys

The bottom drawer (Ctrl/Cmd+J) has four tabs:

- **Logs:** `fg.logs`, filterable by op and stream, with search.
- **Errors:** `fg.errors` with expandable tracebacks.
- **Calls:** `fg.calls` grouped per op (batches, rows out, cached, total CPU, average per batch).
- **Problems:** shown after a check.

The command palette (Ctrl/Cmd+K) offers every view, the Lineage and Data tabs, Check (--strict), Run Pipeline, Export Bundle, the drawer and live toggles, every table and op of the run, and the 20 newest runs.

| Key | Action |
|---|---|
| Ctrl/Cmd+K | Command palette |
| Ctrl/Cmd+B | Toggle sidebar |
| Ctrl/Cmd+J | Toggle drawer |
| 1–5 | Switch view (outside text fields) |
| j / k | Next / previous run |
| Esc | Close hover card, trace and palette |

The URL keeps the state, so links can be shared: `?job=<id>&ref=<ref>&view=assets|code|sql|cache|fleet&tab=tlane|trun|tvar|all|dag|data|meta|py:<path>&asset=<name>&table=<name>&line=<n>&sys=1&live=1`. The values `view=dag` and `view=data` open those tabs of the Code view.

### HTTP API

Every response is JSON with `Cache-Control: no-store` unless noted. Errors are `{"error": "…"}` with status 400, 404 or 500. POST bodies must be JSON objects of at most 2,000,000 bytes sent with `Content-Type: application/json`. When an `Origin` header is present, its host must match `Host`; anything else gets 400. There is no authentication: keep the default `127.0.0.1` bind.

GET:

| Path | Returns |
|---|---|
| `/`, `/index.html`, `/assets/<file>` | The front end from `tools/ide/` (flat names only) |
| `/api/meta` | `project`, `project_filter`, `projects`, `store`, `live_jobs` |
| `/api/refs` | `refs`: `name`, `short`, `run_id`, `kind`, `updated_ms` from `fg.refs` |
| `/api/jobs` | `jobs`: `fg.jobs` rows with code snapshots, filtered by the current project |
| `/api/jobs/<id>/inspect` | Symbols from `fieldgraph.inspect_lane` plus op keys, versions and per-job outcome |
| `/api/jobs/<id>/diagnostics` | `check_lane("job:<id>", strict=True)`: `ok`, `diagnostics` |
| `/api/jobs/<id>/plan` | `plan_lane("job:<id>")`: `entries`, `cached`, `stale`, `new_nodes` |
| `/api/jobs/<id>/telemetry` | The job's `calls` (100), `errors` (50), `logs` (100) and the `ops` it defined |
| `/api/jobs/<id>/sample?table=&column=&limit=5&offset=0&max_len=80&sort_by=&sort_dir=asc` | A page of a table, or of one column or value |
| `/api/jobs/<id>/trace?table=&id=` | `project.trace`: `row`, `errors`, `logs`; blobs become media descriptors |
| `/api/jobs/<id>/cell?table=&id=&col=[&download=1]` | Raw cell bytes with sniffed MIME type; honours `Range` (206) |
| `/api/jobs/<id>/py_source?path=` | `path`, `name`, `content`, only for files the job's `.tlane` imports |
| `/api/jobs/<id>/bundle` | `application/zip` with `pipeline.tlane`, `pipeline.trun`, `pipeline.tvar` |
| `/api/assets` | `assets`: store-wide table and view summaries |
| `/api/assets/<name>` | One asset: columns, coverage, producers, consumers, history, errors, recipe |
| `/api/cache/summary?storage_usd_per_gb_month=&cpu_usd_per_hr=&gpu_usd_per_hr=` | `cache.summary`, each group tagged with a table role |
| `/api/live?job_id=` | `nodes`, `workers`, `leases`, last 50 `jobs`, `edges` and per-op `op_stats` and `error_counts` for active jobs plus `job_id` |

POST:

| Path | Body | Effect |
|---|---|---|
| `/api/sql` | `query` | SQL over system and project tables, at most 200 rows: `columns`, `rows`, `row_count`, `truncated`, `elapsed_ms` |
| `/api/jobs/<id>/sql` | `query`, `scope` (`lane` default, `auto`, `system`) | SQL resolved inside the job's snapshot; `auto` falls back to system scope |
| `/api/jobs/<id>/pin` | `{}` | `job.pin()` |
| `/api/jobs/<id>/tag` | `tag` | `job.tag(tag)` |
| `/api/project` | `project` (a name, or `__all__`) | Reopen the store under another project, or show all projects' jobs |
| `/api/lsp` | `method`, `text`, `uri`, `line`, `col` | One stateless language-server request (see [Language server](#language-server)) |
| `/api/sandbox` | `tlane`, `trun`, `tvar`, `mode` (`check`, `plan`, `run`), `target`, `branch` | Check, plan or submit edited files; `run` returns `job_id` |
| `/api/live/cancel` | `job_id` | `job.cancel()` |
| `/api/cache/simulate` | `mode`, `max_gb`, `max_usd_mo`, `retention_days`, `pricing` | `cache.simulate`: what a GC would free |
| `/api/cache/gc` | same as simulate | `cache.gc` |
| `/api/cache/pin`, `/api/cache/unpin` | `kind` (`edge` default, `group`, `job`), `key`, `label` | Pin or unpin a cache item or a job |
| `/api/cache/drop` | `target`, `dry_run` (default true), `force` | `cache.drop` |

The front end never calls `/api/jobs/<id>/diagnostics`, `/plan` or `/pin`; it uses `/api/sandbox` and `/api/cache/pin` instead. Tests call them.

### Limits

- Every request that touches the project waits on one lock, so a slow SQL query or plan blocks the rest of the UI.
- `/api/jobs/<id>/…` reads all of `fg.jobs` to find the job.
- Planning a recorded job also opens the store directory named in that job's `.trun` when the directory exists. A store copied elsewhere can therefore read the original's catalog during plans (unverified which store answers).

Code: tools/run_ide.py, tools/run_ide_actions.py, tools/run_ide_assets.py, tools/run_ide_cache.py, tools/run_ide_inspect.py, tools/run_ide_live.py, tools/run_ide_media.py, tools/run_ide_recipe.py, tools/run_ide_sql.py, tools/ide/, tests/test_run_ide.py, tests/test_run_ide_cache.py

## VS Code extension

`editors/vscode-tlane` is the VS Code extension `fieldgraph.tlane` ("Fieldgraph (.tlane)", version 1.8.13, VS Code 1.80 or later). It activates on a `tlane` document or a workspace containing a `.trun` file. Language features come from `fg lsp`, with local fallbacks when the server is unavailable, and store features run the `fg` CLI. Its only runtime dependency is `elkjs`.

### Installing

The committed packages are `editors/vscode-tlane/tlane-1.8.4.vsix` to `tlane-1.8.13.vsix`. The newest one does not match the source: it still contains a **Rename Table (fg mv)** command and an older `worker` snippet that the source has since removed. To run the current source, link the folder into VS Code's extension directory and reload the window:

```sh
ln -s "$(pwd)/editors/vscode-tlane" ~/.vscode/extensions/tlane
```

To install a package instead:

```sh
code --install-extension editors/vscode-tlane/tlane-1.8.13.vsix          # committed, older build
cd editors/vscode-tlane && npx @vscode/vsce package                       # fresh package (unverified)
```

Packaging leaves out `*.vsix` files and must include `node_modules/elkjs` (see `.vscodeignore`).

### Features

| Feature | Source |
|---|---|
| Language `tlane` for `.tlane`, `.lane`, `.trun`, `.tvar`; comments, brackets, auto-closing, `#region` folding | `language-configuration.json` |
| Syntax highlighting with embedded SQL in ``sql`…` `` blocks | TextMate grammar `syntaxes/tlane.tmLanguage.json` (`source.tlane`) |
| Semantic highlighting | `fg lsp` `semanticTokens/full`; a local tokenizer when the server is not ready or returns nothing |
| Diagnostics | `fg lsp` `publishDiagnostics`; before the server is ready, `fg check [--no-strict]` on open, save and edit (350 ms debounce, dirty buffers through a temp file) |
| Completion (triggers `.` and `(`), go to definition | `fg lsp`, with local fallbacks |
| Hover | Built-in docs for special syntax (`$~=`, `$=`, `~=`, `=`, `@"tag"`, `.return`, `from[key = …]` …), then `fg lsp` hover, plus a store status card and a five-row table preview (`fg/sql` or `fg sql`, cached 10 s) |
| Inlay hints, quick fixes, document formatting | `fg lsp` only |
| Document symbols (outline) | Local parser |
| Code lenses | On stored tables (`$=`, `$~=`): plan summary, **▶ Run**, **👁 Inspect**, and **❓ Explain** when stale or not run (only **👁 Inspect** on a schema-only editable root). On views: the same. On `run` presets: **▶ Run <name>** |
| Plan overlay | `fg/plan` (or `fg plan --json` when the server is not ready or on a cluster) on open, save and editor switch: cached, stale and new line decorations, a status bar item (`Fieldgraph: N cached · N stale · N new`) and a Plan Diff panel |
| Sync status | `fg/status` (or `fg status --json` under the same conditions), cached 15 s; drives lenses and the Tables view |
| Pipeline DAG | Webview from the server's `fg/graph`, laid out with elkjs: jump to node, open explorer, run target, auto layout, refresh plan |
| Data explorer | Webview over `fg sql`: paging, SQL mode, versions, row trace (`fg table trace`), errors and logs, CSV/JSONL export, run target, copy a Python debug snippet. Its **Dry Run** calls `fg preview`, which the CLI does not have, so it fails |
| Activity bar **Fieldgraph** | Four views: **Runs & Manifest** (active `.trun`, its run presets, connection), **Tables & Pipeline** (tables, views and values with sync badges and typed columns, plus orphans from `fg.tables`), **Jobs & Errors** (last 20 jobs and their errors), **Workers & Cluster** (`fg.workers`, `fg.nodes`) |
| Walkthrough | "Get Started with Fieldgraph (.tlane)": verify `fg`, connect a store or cluster, open the DAG |
| Snippets | `namespace`, `table`, `sql`, `loop`, `actor`, `fn`, `worker`, `tune`, `from_store`, `run`, `pyimport`, `glob` |
| Problem matcher `$tlane-fg-check` | Expects `file:line:col: error[code]: message`; `fg check` prints `fg: L:C: message`, `fg: parse error in <file>: parse error at L:C: …` and `warning: L:C: …`, so it matches nothing today |

### Commands

| Command | Title | What it does |
|---|---|---|
| `tlane.runTarget` | Run Target | `fg run <file>[::target]` with progress and cancel; output in the "Fieldgraph" run channel |
| `tlane.explainTarget` | Explain Target | `fg explain <file>::<target> --json`, formatted into an output channel |
| `tlane.previewTable` | Inspect Table | Opens the data explorer on a table |
| `fieldgraph.openDataExplorer` | Open Data Explorer / SQL | Same explorer, from the Runs view toolbar |
| `tlane.openDag` | Open Pipeline DAG | DAG webview for the active file |
| `tlane.showPlanDiff` | Show Plan Diff | Plan diff panel |
| `tlane.refreshPlan` | Refresh Plan Overlay | Re-plans the file, or every visible editor |
| `tlane.checkFile` | Check File (fg check) | Runs `fg check` on the active file |
| `tlane.switchManifest` | Switch .trun / Connect | Picker: auto-follow the active `.trun`, pin a `.trun`, connect a cluster URL, or connect a store |
| `tlane.switchProfile`, `tlane.connectStore` | Switch Profile, Connect Store or Cluster | Same picker |
| `tlane.openSettings` | Open Settings | Opens the `tlane` settings |
| `tlane.refreshSidebar` | Refresh Sidebar | Refreshes the four views |
| `tlane.revealRange` | Reveal Definition | Opens a file at a range (used by tree items) |
| `tlane.cancelJob` | Cancel Job | `fg job cancel <id>` (inline on running jobs) |
| `tlane.tagJob` | Tag Job | `fg job tag <id> <name>` |
| `tlane.showJobErrors` | Show Job Errors | Opens the explorer on the job's `fg.errors` |

The commands `tlane.refreshConnections`, `tlane.refreshTables`, `tlane.refreshJobs` and `tlane.refreshWorkers` are registered but not listed in the command palette.

### Settings

| Setting | Default | Meaning |
|---|---|---|
| `tlane.fgPath` | `fg` | Path to `fg`; a relative path resolves against the workspace folder |
| `tlane.strictCheck` | `true` | `false` passes `--no-strict` to `fg check` and `fg lsp` |
| `tlane.store` | `""` | Default `--store` |
| `tlane.cluster` | `""` | Default `--cluster`; wins over `tlane.store` |
| `tlane.project` | `""` | Default `--project` |
| `tlane.enableLsp` | `true` | Start `fg lsp`; read once at activation |
| `tlane.inlayHints` | `true` | Show inlay hints |
| `tlane.profiles` | not declared | Array of `{name, project, store, cluster, fgPath}` read by the connection picker, next to a built-in `local` profile |

Connection arguments come from the picker's choice first. In auto-follow or pinned mode, missing values come from settings, then from the `.tlane` file's `project(...)`.

### Finding `fg` and the server

`fg` is also a shell builtin, so the extension always runs an absolute path. With `tlane.fgPath` left at `fg`, it tries these in order:

1. `target/release/fg` and `target/debug/fg` in the document's directory and up to five parents, then in each workspace folder;
2. `~/.local/bin/fg`, `~/.cargo/bin/fg`, `/usr/local/bin/fg`, `/usr/bin/fg`;
3. the first absolute path from `which -a fg`.

At activation it spawns `<fg> lsp` (plus `--no-strict` when `tlane.strictCheck` is false) over stdio and keeps open documents in sync with it. Requests time out after 10 s. If the server exits, it restarts with backoff of 1, 2, 4 and 8 s. After four crashes within 60 s it stops trying and the local providers take over. The extension's log goes to the "Fieldgraph" output channel, with lines prefixed `[fg-lsp]`. Plan, status and SQL previews go through the server's custom methods, except on a cluster connection, where they run the CLI.

Code: editors/vscode-tlane/src/activate.js, editors/vscode-tlane/src/lsp/, editors/vscode-tlane/src/providers/, editors/vscode-tlane/src/core/, editors/vscode-tlane/src/sidebar/, editors/vscode-tlane/src/dag/, editors/vscode-tlane/src/explorer/, editors/vscode-tlane/package.json

## Language server

The `.tlane` language server is part of `fg-lane` and shares its parser, resolver and checker with `fg check`. Every document is analysed in full on open and on change, so diagnostics are the same as `fg check --json` on that file. Unsaved buffers of other open files are used in their place when resolving imports.

There are two ways to reach it:

- **`fg lsp [--no-strict]`**: JSON-RPC 2.0 over stdio with `Content-Length` framing and full-document sync. Strict checking is on unless `--no-strict` is given. The VS Code extension and the Neovim plugin use this; any LSP client can.
- **`fieldgraph._native.lsp_query(text, uri, method, line, col)`**: one request against a fresh server holding a single document. Method names without a `/` get a `textDocument/` prefix, and `diagnostics` returns the diagnostics array directly. The Run IDE exposes it as `POST /api/lsp`.

| Method | Result |
|---|---|
| `initialize` | Capabilities below; `serverInfo` `fg-lsp` with the crate version |
| `textDocument/didOpen`, `didChange`, `didSave` (with `text`), `didClose` | Re-analyses and publishes `textDocument/publishDiagnostics`: errors (severity 1) and warnings (severity 2) from the checker, or the parse error |
| `textDocument/hover` | Column type for `table.col`; op signature, source file and docstring; a table or view as an interface listing column types and producing ops; record types; `view`, `actor`, `loop` or `value` labels |
| `textDocument/definition` | For ops, the `def` or `class` in the Python file; otherwise the `let`, column, field, `fn`, `op`, `actor` or import that binds the name |
| `textDocument/completion` | After `table.`: columns (not `_`-prefixed); after a record-typed column or a record name: its fields; inside `tune(`, `worker(`, `Batch(`, `run(`, `storage(`, `stream(`, `project(`: their options; otherwise keywords, tables and ops |
| `textDocument/inlayHint` | `: type` after table columns and after `let x = op(...)` bindings, when the type is known and not `any` |
| `textDocument/codeAction` | Quick fixes: replace untyped `dict` with `json`; wrap an argument in `stream(...)` |
| `textDocument/formatting` | One edit replacing the document with `fg fmt` output |
| `textDocument/semanticTokens/full` | Legend types `function`, `class`, `property`, `variable`, `type`, `operator`, `keyword`, `parameter`, `namespace`; modifiers `declaration`, `readonly` |
| `fg/graph` (`uri` or `file`) | Column-level graph of the file and its imports, for the DAG view |
| `fg/plan` (`filePath`, `varFiles`, `target`, `project`, `store`) | `fg plan` report; only under `fg lsp` |
| `fg/status` (same parameters) | `fg status` report; only under `fg lsp` |
| `fg/sql` (`filePath`, `query`, `project`, `store`) | `{rows}` as JSON objects; only under `fg lsp` |
| `shutdown`, `exit` | Stop |

The `fg/plan`, `fg/status` and `fg/sql` handlers open the store named by the parameters, the file's `fg.toml` profile or the `.trun`, read-only, and keep one connection per store and project for the life of the server. The server declares no code-lens provider: the lenses in VS Code and in the Run IDE are computed by those clients.

Code: crates/fg-lane/src/lsp.rs, crates/fg-lane/src/lsp_nav.rs, crates/fg-lane/src/lsp_features.rs, crates/fg/src/lane.rs, crates/fg/src/lane_run.rs, crates/fg-py/src/lib.rs, crates/fg-lane/src/tests/lsp.rs

## Tree-sitter grammar

`editors/tree-sitter-tlane` is a Tree-sitter grammar for all three file kinds. It follows the hand-written parser in `crates/fg-lane` (lexer, items, expressions, types), which stays the authority; the grammar is for editors: Neovim, Helix, Zed and anything else that reads Tree-sitter.

| File | Contents |
|---|---|
| `grammar.js` | The grammar. A `.tvar` is a list of `name = value` bindings in the same grammar. |
| `src/scanner.c` | Two external tokens: a call's `(` only on the same line as what precedes it (so `(a, b) $= f(x)` on a new line is a tuple column, as in `parse_postfix`), and the raw text of `` sql`…` `` templates up to the next `` ` `` or `${`, so `#` and `//` inside SQL aren't comments |
| `src/parser.c`, `src/grammar.json`, `src/node-types.json` | Generated by `tree-sitter generate`; committed so builds need no Node |
| `queries/highlights.scm` | Highlight captures in Neovim's standard names (`@keyword`, `@type`, `@function.call`, `@variable.member`, …) |
| `queries/injections.scm` | `` sql`…` `` template text as SQL (the `${…}` holes stay tlane); comments as `comment` |
| `queries/folds.scm`, `queries/indents.scm` | Folding and nvim-treesitter indentation |
| `test/corpus/*.txt` | `tree-sitter test` cases with their expected trees |
| `check-corpus.sh` | Parses every `.tlane`/`.trun`/`.tvar` file in the repository and every `tlane`/`trun`/`tvar` code block in `manual/`, and fails on any `ERROR` or `MISSING` node |

After changing the language or the grammar:

```sh
cd editors/tree-sitter-tlane
tree-sitter generate          # regenerate src/ from grammar.js (needs Node; both are in the dev shell)
tree-sitter test              # the corpus tests; `--update` rewrites expected trees after a deliberate change
./check-corpus.sh             # every pipeline file and manual example still parses
```

`lint` in the dev shell runs `check-corpus.sh`, and `nix flake check` runs both checks (`checks.<system>.tree-sitter-tlane`). `nix build .#tree-sitter-tlane` builds the parser library.

Code: editors/tree-sitter-tlane/, nix/editors.nix

## Neovim

`editors/nvim` is a Neovim package (0.11 or later) for `.tlane`, `.trun` and `.tvar` files:

| Part | What it does |
|---|---|
| `ftdetect/tlane.lua` | Filetype `tlane` for all three extensions; enables the language server |
| `lsp/tlane.lua` | Runs `fg lsp` (`--no-strict` when `vim.g.tlane_strict = false`). The binary is `vim.g.tlane_fg`, else `fg` on `PATH`, else the checkout's `target/release/fg` or `target/debug/fg` |
| `plugin/tlane.lua` | Enables the language server (also done in `ftdetect/`, because lazy.nvim doesn't source other packages' `plugin/`) |
| `ftplugin/tlane.lua` | `//` comments, four-space indentation as `fg fmt` writes it, Tree-sitter highlighting and folding when the parser is installed, nvim-treesitter indentation when nvim-treesitter is present |

Install it from the checkout:

```sh
editors/build-nvim.sh    # builds editors/nvim/parser/tlane.so and links editors/nvim/queries/tlane
```

```lua
-- init.lua
vim.opt.runtimepath:prepend("/path/to/tensorlane/editors/nvim")
-- or with lazy.nvim: { dir = "/path/to/tensorlane/editors/nvim" }
```

Or from Nix: `nix build .#tlane-nvim` produces the same package with the parser and queries in place. It finds `fg` on `PATH` (or set `vim.g.tlane_fg`), because the plugin doesn't depend on a particular `fg` build.

Neovim starts `fg lsp` directly, not through a shell, so the bash `fg` builtin doesn't get in the way. SQL inside templates is highlighted only when a Tree-sitter `sql` parser is installed (for example through nvim-treesitter); otherwise it shows as a string.

Code: editors/nvim/, editors/build-nvim.sh, nix/editors.nix

## Agent skill

`skills/fieldgraph` is an agent skill: a `SKILL.md` with `name` and `description` front matter, plus reference guides that the agent reads on demand. The description triggers it whenever an agent works on `.tlane`, `.trun` or `.tvar` files, runs `fg` commands, or edits code that imports `fieldgraph`. The repository has no installer; copy or link the folder into your agent's skills directory (for Claude Code, `.claude/skills/fieldgraph` in a project or `~/.claude/skills/fieldgraph`) (unverified for other agents). AGENTS.md requires every language or CLI change to update the skill in the same change.

| File | Covers |
|---|---|
| `SKILL.md` | File roles, tiers, non-negotiable rules, banned anti-patterns, reusability rules, good patterns, CLI loop |
| `references/pipeline.md` | Building a pipeline |
| `references/new-data.md` | Running on new data through `from_store` roots |
| `references/edit-op.md` | Changing what an op computes |
| `references/patterns.md` | Bad-versus-good examples |
| `references/performance.md` | Batched, lean, offline CPU and GPU ops |
| `references/sql.md` | Queries over system tables, admin commands |
| `references/debug.md` | A failed or hung job |
| `references/slow.md` | A slow job |
| `references/training.md` | Training with live metrics and checkpoints |
| `references/review.md` | Human corrections through editable tables |

An agent loads `SKILL.md`, follows its loop (orient with `fg check`, `fg status` and SQL on `fg.tables` / `fg.ops WHERE current`; edit; verify with `fg check`, `fg fmt --check`, `fg run` and `fg.errors`), and opens a reference when a task matches it.

Key rules, in short:

- Batch for real: an op that takes `list[T]` runs one batched forward pass, never a loop over single rows.
- Model URIs live in `.tlane` through `fieldgraph.assets.asset("hf://…@<sha>", files = […])`. Ops take `Path`s and never download (`local_files_only=True`, no `hf_hub_download`, no `git clone`).
- Every parameter an op accepts must take effect.
- Verify with a real `fg run`, never a script that calls ops directly.
- Record types are declared as `.tlane` `type`s and generated with `fg codegen --all`. No bare `dict`, `Any` or `object`, no 1-field wrappers, no status/error wrappers, nesting depth at most 2, and no whole tables passed to per-row ops.
- Joins, filters and aggregates belong in SQL. No `../` Python imports (use `fg.toml` sources). No op factories. No `@cache` singletons. No hidden caches or raw path strings.
- Batch sizes and placement belong in `.trun` (`tune`, `worker` with `vram`, `ram`, `cpu`, `count`); never `env =`, `gpu =` or `memory =`.
- Every `run` has a self-contained `name` and `description`.

Where the skill disagrees with the code:

| Skill says | Code does |
|---|---|
| `p.inspect(...)`, `p.plan(...)`, `p.sample(...)` (`SKILL.md:224-226`) | `Project` has no such methods. Use `fieldgraph.inspect_lane(tlane, tvar)`, `p.plan_lane(...)`, `p.preview(...)` or `fieldgraph.cache.sample_target(...)` |
| `p.cache.simulate_gc(...)` (`SKILL.md:227`) | The method is `p.cache.simulate(...)` |
| `fg share speech.clips --to lab` (`references/sql.md:67`) | No `share` command; `fg project` has only `rm` |
| Run IDE "over any local or R2/S3 store" (`SKILL.md:228`) | `--store` accepts a directory or URI; only local stores were exercised (unverified for object stores) |

Code: skills/fieldgraph/SKILL.md, skills/fieldgraph/references/

## GPU node autoscaler

`tools/autoscaler.py` is a standard-library script that grows and shrinks a cluster with your own launch and teardown commands. Each poll reads `SUM(queued)` from `fg.edges` and the hosts in `fg.workers WHERE alive` through `fg sql`, with `FG_SQL_FORMAT=json`. It wants `ceil(queued / rows-per-node)` hosts, never fewer than the busy ones, clamped to `--min-nodes` and `--max-nodes`. It launches the missing hosts, minus launches still within the boot grace period, and tears down hosts that have been idle for `--idle-seconds` while nothing is queued. Every host with a live worker counts, not only GPU hosts.

```sh
python3 tools/autoscaler.py --cluster https://coord.example.com:7700 --token "$FG_TOKEN" \
  --max-nodes 4 --rows-per-node 1000 --idle-seconds 300 \
  --launch-cmd "my-cloud rent --onstart 'FG_TOKEN={token} fg cluster node --connect {cluster}'" \
  --teardown-cmd "my-cloud release {node}" --dry-run --once
```

| Option | Default | Meaning |
|---|---|---|
| `--fg-bin` | `fg` | CLI path |
| `--cluster`, `--project`, `--store`, `--token` | `$FG_CLUSTER`, `$FG_PROJECT`, `$FG_STORE`, `$FG_TOKEN` | Passed to `fg sql`; the token goes in `FG_TOKEN` |
| `--interval` | 15 | Seconds between polls |
| `--min-nodes`, `--max-nodes` | 0, 4 | Bounds |
| `--rows-per-node` | 1000 | Queued rows one host should take |
| `--idle-seconds` | 300 | Idle time before teardown |
| `--boot-grace-seconds` | 180 | How long a launch counts as pending |
| `--launch-cmd` | none | Shell template; `{cluster}`, `{token}`, `{count}`, `{index}` |
| `--teardown-cmd` | none | Shell template; `{node}`, `{host}`, `{cluster}`, `{token}` |
| `--dry-run` | off | Print hooks instead of running them |
| `--once` | off | One poll, then exit |

Code: tools/autoscaler.py
