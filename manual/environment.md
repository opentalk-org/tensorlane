# Environment variables

This chapter lists every environment variable Fieldgraph reads, grouped by purpose, with the process that reads it, its default, its effect and the source file; then the variables Fieldgraph sets for the processes it starts, the ones only tools and tests use, and names that appear in `docs/` or `skills/` but that no code reads. Command-line flags that mirror a variable are described in [cli.md](cli.md).

The processes named in the "Read by" columns:

| Process | What it is |
|---|---|
| CLI | an `fg` client command (`fg run`, `fg sql`, …) |
| local host | the process hosting a local store: an `fg` command, a Python `Project`, or the Run IDE (see [cli.md](cli.md#local-mode)); it runs a coordinator and an embedded node |
| server | `fg cluster server` |
| node | `fg cluster node`, `fg worker start`, or the embedded node of a local host |
| worker | a Python worker process started by a node |
| Python client | the `fieldgraph` package in your own Python process |

## Where to connect

| Variable | Read by | Default | Effect | Source |
|---|---|---|---|---|
| `FG_PROJECT` | CLI | none | Value of `--project` for every client command and `fg cluster add`. Without it, local job and admin commands fail with `--project or FG_PROJECT is required` | crates/fg/src/main.rs |
| `FG_STORE` | CLI, server, node | none | Value of `--store` for client commands (default store then `~/.fieldgraph/<project>`) and of `fg cluster server --store`. For a node, the cluster store root to read project data under, instead of the root the server announces. Pipeline files conventionally read it with `env("FG_STORE", default = …)`. Exported, it conflicts with `--cluster` | crates/fg/src/main.rs, crates/fg/src/lane.rs, crates/fg/src/server.rs |
| `FG_CLUSTER` | CLI, node | none | Value of `--cluster` (the server's client address, `host:7700`), of `--connect` for `fg cluster node` and `fg worker start` (the node address, `host:7701`), and of `fg cluster add --cluster`. One variable serves both ports, so a node usually needs an explicit `--connect`. The Python client doesn't read it | crates/fg/src/main.rs |
| `FG_PROFILE` | CLI | none | Value of `--profile`: a `[profiles.<name>]` table of `fg.toml` supplying `store`, `cluster` and `project` | crates/fg/src/main.rs, crates/fg/src/lane_run.rs |
| `FG_SQL_FORMAT` | CLI | `table` | How query rows print: `table`, `csv` or `json` (JSON lines). Any other value fails the command | crates/fg/src/cli_fmt.rs |

Code: crates/fg/src/main.rs, crates/fg/src/lane_run.rs

## Cluster security

| Variable | Read by | Default | Effect | Source |
|---|---|---|---|---|
| `FG_CA` | CLI, node, Python client | `~/.fieldgraph/ca.pem` | The CA certificate (PEM) trusted when dialing a cluster. The Python client refuses to connect when the file doesn't exist | crates/fg-link/src/carrier_tcp.rs, python/fieldgraph/project.py |
| `FG_TOKEN` | CLI, node, Python client | none | Token secret (from `fg token create`) presented on every cluster connection. A cluster with tokens refuses connections without one (`this cluster needs a token: set FG_TOKEN`). `fg cluster node join` uses the URI's token instead | crates/fg-link/src/carrier_tcp.rs, crates/fg/src/server.rs, crates/fg-coordinator/src/preflight.rs |
| `FG_HOST` | server, node | server: `localhost`; node: `/proc/sys/kernel/hostname` | Server: the DNS name put in its TLS certificate when the CA is first created (with `127.0.0.1`; not reissued later), and the host written into join URIs when it listens on `0.0.0.0`. Node (cluster): its id and host name in `fg.nodes` and `fg.workers`, the name `fg cluster rm` takes, and a label that a worker's `hosts` list can match | crates/fg/src/tls.rs, crates/fg/src/server.rs, crates/fg-node/src/host.rs |
| `FG_LISTEN` | server | `0.0.0.0:7700` | Client listener address; the node listener takes the next port. `host:0` picks a free pair of ports | crates/fg/src/server.rs |
| `FG_SEAL_KEY_FILE` | local host, server | `$XDG_CONFIG_HOME/fieldgraph/seal.key` | The 32-byte key that seals secrets (`fg secret set`) and store secret keys (`fg store set --secret-key-stdin`). Created with mode 0600 when missing. Secrets sealed with one key don't open with another | crates/fg-coordinator/src/admin.rs |
| `XDG_CONFIG_HOME` | local host, server | `~/.config` | Base directory of the default sealing key | crates/fg-coordinator/src/admin.rs |

Code: crates/fg/src/tls.rs, crates/fg-link/src/carrier_tcp.rs, crates/fg-coordinator/src/admin.rs

## Runtime tuning

| Variable | Read by | Default | Effect | Source |
|---|---|---|---|---|
| `FG_COMMIT_INTERVAL_MS` | local host, server, node | `10000` | Commit interval in milliseconds (a plain integer; `1s` is an error). The server also sets node heartbeats to the smaller of this and 5 s, and the lease TTL to three heartbeats | crates/fg-model/src/config.rs, crates/fg-embed/src/config.rs, crates/fg/src/server.rs |
| `FG_LEASE_DEADLINE` | node | `120` | How long a lease waits on an unreachable coordinator before failing: seconds, or an integer with `s`, `m`, `h` or `d` | crates/fg-model/src/config.rs, crates/fg-node/src/engine.rs |
| `FG_DISK_CACHE` | any process opening an `s3://` store | `10G` | Byte budget of the local cache of byte ranges read from the object store: bytes, or an integer with `K`, `M`, `G` or `T` and an optional `B` (powers of 1024) | crates/fg-model/src/config.rs, crates/fg-embed/src/config.rs, crates/fg-store/src/diskcache.rs |
| `FG_RETENTION` | local host, server | `7d` | Retention window of the coordinator's garbage collection (`Project.gc()`, `fg store gc` on a cluster): seconds, or an integer with `s`, `m`, `h` or `d`. The local `fg store gc` ignores it and uses `--older-than` | crates/fg-coordinator/src/admin.rs |
| `FG_WORKER_IDLE_MS` | node | `60000` | How long an idle pooled worker process lives before it's stopped. A value that isn't an integer is ignored | crates/fg-node/src/gpu.rs, crates/fg-node/src/engine.rs |
| `FG_GPU_WORKER_IDLE_MS` | node | the smaller of `FG_WORKER_IDLE_MS` and `15000` | The same for workers that hold a GPU | crates/fg-node/src/gpu.rs |
| `CUDA_VISIBLE_DEVICES` | node | all GPUs the driver lists | Limits the GPUs the node offers: the entries up to the first empty or negative one, at most the driver's count. Workers inherit it | crates/fg-node/src/gpu.rs |
| `HOSTNAME` | local host, server | empty | Recorded in the store lease as the holder's host, for diagnostics | crates/fg-store/src/lease.rs |

Code: crates/fg-model/src/config.rs, crates/fg-node/src/gpu.rs

## Python and op environments

| Variable | Read by | Default | Effect | Source |
|---|---|---|---|---|
| `FG_PYTHON` | local host, server, node | see below | The interpreter that runs Python workers when an op has no environment of its own. Blank counts as unset | crates/fg-embed/src/config.rs |
| `VIRTUAL_ENV` | local host, server, node | none | When `FG_PYTHON` is unset and `$VIRTUAL_ENV/bin/python3` exists, workers use it | crates/fg-embed/src/config.rs |
| `PYTHONPATH` | node | none | Extra directories searched for the `fieldgraph` package when a node links it into a uv-built op environment | crates/fg-node/src/env_uv.rs |
| `FG_REFRESH_GIT` | CLI, Python client, language server | off | `1` or `true`: re-fetch `git:`/`github:` sources whose revision isn't a full commit SHA, instead of reusing the copy in `~/.cache/fieldgraph/git` | crates/fg-lane/src/manifest.rs |
| `FG_NO_REGISTRY` | Python client | off | `1`: don't append `<project>\t<store>` to `~/.fieldgraph/projects` when a local project opens. The CLI never writes this file | crates/fg-embed/src/config.rs |

Without `FG_PYTHON` and `VIRTUAL_ENV`, the worker interpreter is the first `.venv/bin/python3` or `python/.venv/bin/python3` found in the current directory or one of its parents, then in the directory of the running executable or one of its parents, else `python3` on `PATH`. The Nix package of `fg` wraps the binary to set `FG_PYTHON` to its bundled Python when neither variable is set.

Workers of a local host inherit the host's whole environment. Workers of a cluster node never see `AWS_*`, `AZURE_*`, `GOOGLE_*`, `FG_STORE`, `FG_TOKEN` or `FG_SEAL_KEY*`; a node policy with an `env` list (`fg cluster node --policy`) also removes every variable outside a base set (`PATH`, `HOME`, `USER`, `LOGNAME`, `SHELL`, `LANG`, `LC_*`, `TERM`, `TMPDIR`, `TZ`, `XDG_*`, `UV_*`, `PYTHON*`, `VIRTUAL_ENV`, `CUDA_*`, `LD_LIBRARY_PATH`, `NIX_LD*`, `FG_*`) and that list. `uv`, which builds op environments, reads its own `UV_*` variables.

Code: crates/fg-embed/src/config.rs, crates/fg-node/src/env.rs, crates/fg-node/src/env_uv.rs

## Object stores and remote data

| Variable | Read by | Default | Effect | Source |
|---|---|---|---|---|
| `AWS_*`, `GOOGLE_*`, `AZURE_*` | any process opening an object store | none | Passed, lowercased, as `object_store` options. For `s3://` stores the keys `AmazonS3ConfigKey` knows apply (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`, `AWS_REGION`, `AWS_DEFAULT_REGION`, `AWS_ENDPOINT`, `AWS_ALLOW_HTTP`, …); others are ignored. Stores open only as `s3://`, `file://` or a path, so `GOOGLE_*` and `AZURE_*` matter only for `fg store set` targets checked by `fg cluster doctor` | crates/fg-store/src/objstore.rs, crates/fg-embed/src/config.rs |
| `AWS_*` | the process reading `s3://` Parquet sources | none | Credentials and endpoint for `from_parquet("s3://…")` seeds | crates/fg-store/src/ext_parquet.rs |
| any name containing `ENDPOINT` | any process opening an `s3://` store | | Hashed, with the store URI, into the name of the local catalog cache directory, so a different endpoint gets its own catalog copy | crates/fg-embed/src/config.rs |
| `HF_TOKEN` | the process reading Hugging Face Parquet; worker | none | Bearer token for `https://huggingface.co/…` Parquet sources, and for `fieldgraph.assets` downloads of `hf://` and Hugging Face URLs. This is unrelated to `secret("HF_TOKEN")` in `.tlane`, which takes its value from `fg secret set` | crates/fg-store/src/ext_parquet.rs, python/fieldgraph/assets.py |

Code: crates/fg-store/src/objstore.rs, crates/fg-store/src/ext_parquet.rs

## Paths and caches

| Variable | Read by | Default | Effect | Source |
|---|---|---|---|---|
| `HOME` | all | empty | Base of `~/.fieldgraph/<project>` (default local store), `~/.fieldgraph/server/` (server CA, keys, coordinator id), `~/.fieldgraph/ca.pem` (cluster CA), `~/.fieldgraph/cluster-add.log`, `~/.fieldgraph/projects` (Python registry), `~/.config` and `~/.cache` defaults, `~/.cache/fieldgraph/node/<project>` (cluster node work directories, which ignore `XDG_CACHE_HOME`) and `~/.cache/fieldgraph/git` (git sources) | crates/fg/src/main.rs, crates/fg/src/server.rs, crates/fg/src/ssh.rs, crates/fg-embed/src/config.rs, crates/fg-lane/src/manifest.rs |
| `XDG_CACHE_HOME` | local host, Python client | `~/.cache` | Base of `fieldgraph/embed/<pid>-<n>/` (embedded node work directories, removed when the host exits), `fieldgraph/<hash>/` (local catalog of an `s3://` store and its range cache), `fieldgraph/<project>/` (Python projects), `fieldgraph/uv-locks/` (generated uv locks) and the Python client's blob cache | crates/fg-embed/src/config.rs, crates/fg-embed/src/py_deps.rs, python/fieldgraph/project.py |
| `TMPDIR` | all Rust processes | `/tmp` | Directory of the Unix sockets of local hosts and workers (when the path is short enough for a socket, else `/tmp/fg-<uid>`), of `fg run --scratch` stores, of catalog snapshot files, and the disk `fg cluster doctor` checks. Python workers get a per-call temporary directory through `tempfile`, not through `TMPDIR` | crates/fg-link/src/carrier_unix.rs, crates/fg-embed/src/lane.rs, crates/fg-coordinator/src/preflight.rs |

Code: crates/fg-embed/src/config.rs, crates/fg-link/src/carrier_unix.rs

## Variables in pipeline files

`env("NAME", default = …)` in a `.tlane`, `.trun` or `.tvar` file reads `NAME` in the process that lowers the file (the CLI, the Python client or the language server), at lowering time. A variable called `NAME` (or its lowercase form) in the project's `.tvar` bindings wins over the environment; the default applies when neither exists. The idiom `project("x", store = env("FG_STORE", default = "./store"))` is how `FG_STORE` reaches a pipeline. See [language.md](language.md).

Code: crates/fg-lane/src/tvar.rs

## Variables Fieldgraph sets

| Variable | Set by → for | Value |
|---|---|---|
| `FG_WORKER_LINK` | node → worker | Path of the Unix socket the worker dials (read by `fieldgraph._native`) |
| `FG_PACK_DIR` | node → worker | Directory of the store's local blob packs, for reading blobs without copies (read by `fieldgraph.blob`) |
| `FG_VRAM_BYTES` | node → worker | The worker pool's `vram`, in bytes, when it declares one; for op code |
| `OMP_NUM_THREADS`, `MKL_NUM_THREADS`, `OPENBLAS_NUM_THREADS`, `NUMEXPR_NUM_THREADS`, `RAYON_NUM_THREADS` | node → worker | The thread count of the worker's sizing profile, for workers sized by profile |
| `RANK`, `WORLD_SIZE`, `LOCAL_RANK`, `PEERS`, `MASTER_ADDR`, `MASTER_PORT` | node → worker, per call | Rank layout of a multi-rank lease; set in `os.environ` for the duration of each call |
| `JE_ARROW_MALLOC_CONF`, `OPENBLAS_THREAD_TIMEOUT` | `import fieldgraph` | `background_thread:false` and `4`, unless already set |
| `HF_HUB_ENABLE_HF_TRANSFER` | `fieldgraph.assets` | `1` before Hugging Face downloads, unless already set |
| `UV_PROJECT_ENVIRONMENT` | node → `uv sync` | The directory of the op environment being built |
| `GIT_TERMINAL_PROMPT` | loader → `git` | `0` when fetching `git:` sources |
| `FG_TUNNEL` | `fg cluster add` → its detached copy | The join URI; when set, `fg cluster add` runs as the tunnel keeper. Don't set it by hand |
| `FG_LISTEN` | server → itself after `fg cluster update` | The address it listened on, so the new binary binds the same ports |

Code: crates/fg-node/src/procs.rs, crates/fg-node/src/host.rs, crates/fg-node/src/budget.rs, crates/fg-node/src/zset.rs, python/fieldgraph/worker.py, python/fieldgraph/__init__.py

## Tools and packaging

| Variable | Used by | Effect |
|---|---|---|
| `FG_STORE`, `FG_PROJECT` | `tools/run_ide.py` | Defaults of `--store` (`.fg`) and `--project` (`default`) |
| `FG_CLUSTER`, `FG_PROJECT`, `FG_STORE`, `FG_TOKEN` | `tools/autoscaler.py` | Defaults of its options; it runs `fg` with `FG_SQL_FORMAT=json` and its token |
| `FG_SQL_FORMAT` | VS Code extension | Set to `json` for the `fg` processes it starts |
| `FG_PYTHON` | Nix package wrapper | Set to the bundled Python when neither `FG_PYTHON` nor `VIRTUAL_ENV` is set; `uv` is put on `PATH` |
| `UV_PYTHON`, `UV_PYTHON_DOWNLOADS`, `UV_PYTHON_PREFERENCE`, `LD_LIBRARY_PATH`, `FG_IDE_STORE`, `FG_CLUSTER_STORE` | dev shell (`flake.nix`) | Set for every shell. The `cluster` shell adds `FG_CLUSTER=127.0.0.1:7700` and `FG_CA`; its services use `FG_IDE_PORT`, `FG_IDE_PROJECT` and `FG_NODES`. See [development.md](development.md) |

Code: tools/run_ide.py, tools/autoscaler.py, editors/vscode-tlane/src/explorer/sql_runner.js, nix/packages.nix, flake.nix

## Tests and builds only

These are read only by tests or build scripts:

| Variable | Read by | Effect |
|---|---|---|
| `FG_MVP` | crates/fg-testkit/src/lib.rs, tests/conftest.py | Highest MVP level whose tests run (default `5`, all) |
| `FG_BIN` | tests/conftest.py | The `fg` binary the Python integration tests run (default `target/debug/fg`) |
| `FG_HYGIENE` | tests/hygiene_audit.py | Turns on the hygiene audit of the Python tests |
| `UV_CACHE_DIR`, `PYTEST_XDIST_WORKER` | tests/conftest.py, tests/hygiene_audit.py | uv cache shared by tests; pytest-xdist worker id |
| `FG_TEST_DIED`, `FG_TEST_REFS_TRAIN_COUNT`, `FG_TEST_BRANCHES_LOG`, `FG_TEST_OOM_SIZES`, `FG_TEST_GATE`, `FG_TEST_OVERLAY_LOG`, `FG_TEST_CALL_LOG` | crates/fg-embed/tests/ | Hand values and log files between a test and the op code or child process it starts |
| `FG_TEST_PEER` | crates/fg-link/tests/carriers.rs | Marks the peer process of a carrier test |
| `FG_TEST_W` | crates/fg-node/src/tests/procs.rs | Set on test workers to tell them apart |
| `CARGO_CFG_DEBUG_ASSERTIONS`, `OUT_DIR`, `RUSTC` | crates/fg-deps-dylib/rpath.rs | Cargo's build-script variables; debug builds get an rpath to `target/<profile>/deps` |

`FG_X` (crates/fg/src/tests/cli.rs) and `FG_DEMO_STORE_UNUSED` (crates/fg-lane/src/tests/check_lower.rs) are placeholder names in tests, not variables anything reads.

## Names that nothing reads

These appear in `docs/` or `skills/` but no code reads them on this build:

| Name | Mentioned in | What the code does instead |
|---|---|---|
| `FG_CATALOG` | docs/architecture.md | A local store's catalog is always `<store>/_catalog/catalog.sqlite`; an `s3://` store's is under `$XDG_CACHE_HOME/fieldgraph/<hash>/` |
| `FG_STATE_DIR` | skills/fieldgraph/references/slow.md | The server keeps its state under `~/.fieldgraph/server/` and each project's catalog in its store |
| `FG_LOG`, `RUST_LOG` | skills/fieldgraph/references/slow.md | There is no log filter; processes print errors and a few status lines to stderr |
| `FG_CLUSTER` (for Python) | docs/design.md | The Python client connects to a cluster only through its explicit `cluster` argument |
