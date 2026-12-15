# Running a cluster

This chapter covers running Fieldgraph across processes and machines: the difference between local and cluster mode, starting a coordinator (`fg cluster server`), adding worker nodes (`fg cluster node`, join URIs, `fg cluster add` over SSH), connecting clients, tokens and organizations, sealed secrets, object stores and catalogs, how workers are placed and sized on nodes, and the commands for operating a running cluster. It ends with a walkthrough for a coordinator plus one GPU node on another machine and a note on this repository's `cluster` dev shell. Every command in this chapter calls the `fg` binary; in bash and zsh `fg` is also a builtin, so call it by path (for example `target/debug/fg`) or make sure the binary comes first in `PATH`.

## Local mode and cluster mode

A project runs in one of two modes.

| | Local mode | Cluster mode |
| --- | --- | --- |
| Started by | `fg.project(name)` or `fg.project(name, store=...)` in Python; any `fg` command given `--store`/`FG_STORE`, or neither (store `~/.fieldgraph/<project>`) | `fg cluster server --store ...` plus one or more `fg cluster node` processes |
| Coordinator | In the first process that opens the store | The `fg cluster server` process |
| Workers | On the machine that opened the store | On every connected node |
| Selected by | No `cluster` | `cluster="host:port"` in Python, `--cluster`/`FG_CLUSTER` on the CLI |
| Access control | None | Tokens, once the first one exists |
| Survives the client exiting | No: when the hosting process exits, its running jobs fail and the next opener becomes the host | Yes |

In local mode the first process to open a store writes its Unix socket path into `<catalog dir>/host.lock` and hosts the coordinator and a node in-process; later processes on the same machine dial that socket and share it. Use local mode for development, notebooks and single-machine runs. Use cluster mode when work must run on other machines, when several users or machines share one store, when jobs must outlive the client, or when you need tokens.

```text
  clients (fg CLI, Python)                 coordinator host
 ┌─────────────────────────┐   TLS     ┌───────────────────────────────┐
 │ FG_CLUSTER=<host>:7700  │──────────►│ fg cluster server             │
 │ FG_CA, FG_TOKEN         │   :7700   │  clients :7700   nodes :7701  │
 └─────────────────────────┘           │  cluster coordinator          │
             │                         │  one coordinator per project  │
             │ actor calls             └──────────────┬────────────────┘
             │                                        │ node links (node dials :7701)
             ▼                                        ▼
 ┌──────────────────────────────────────────────────────────────────────┐
 │ fg cluster node (any number of hosts)                                │
 │  data port <ip>:<ephemeral>, Python worker processes                 │
 └──────────────────────────────────┬───────────────────────────────────┘
                                    │ Lance data, blobs, catalog snapshots
                                    ▼
             ┌────────────────────────────────────────────────┐
             │ store: local path or s3://bucket/prefix        │
             └────────────────────────────────────────────────┘
```

Code: crates/fg-embed/src/lib.rs, crates/fg/src/main.rs

## Starting a coordinator

```sh
fg cluster server --store s3://bucket/fieldgraph
```

| Option | Default | Meaning |
| --- | --- | --- |
| `--store <uri>` | `FG_STORE`; required | Cluster store root: a local path, `file://` path or `s3://bucket/prefix` (see [Object stores and catalogs](#object-stores-and-catalogs)). Use an absolute path: nodes receive this string as typed. |
| `--force-takeover` | off | Take the store lease from a live coordinator, which then stops. Prints a warning. |
| `--snapshot-interval <d>` | `60s` | How often changed catalogs are snapshotted to the store. A whole number with `ms`, `s`, `m` or `h`. |

| Environment | Default | Meaning |
| --- | --- | --- |
| `FG_LISTEN` | `0.0.0.0:7700` | Client listener `host:port`. The node listener binds the next port. With port `0` the server picks a free consecutive pair (up to 64 tries). |
| `FG_HOST` | `localhost` | The name written into the server certificate (with `127.0.0.1`) when the CA is first made, and the host a join URI names when the server listens on `0.0.0.0`. A DNS name or an IP address. |
| `FG_COMMIT_INTERVAL_MS` | `10000` | Commit interval. Node heartbeats run every `min(interval, 5 s)` and a node lease lasts three heartbeats. |
| `HOME` | | The CA, server key and coordinator id live under `$HOME/.fieldgraph/server`. |
| `FG_SEAL_KEY_FILE`, `XDG_CONFIG_HOME` | `~/.config/fieldgraph/seal.key` | The secret-sealing key (see [Secrets](#secrets)). |
| `AWS_*` | | Credentials and endpoint for an `s3://` store. |

Once it listens the server prints one line to stderr, which scripts parse for the two addresses:

```text
fg server: clients on 0.0.0.0:7700, nodes on 0.0.0.0:7701
```

Clients connect to the first address, nodes to the second. A node pointed at the client port fails with `a cluster link starts with project/<name>, not projects`. An explicit port whose successor is taken is an error. SIGTERM or Ctrl-C stops the server cleanly: it snapshots every catalog once more and deletes its store lease.

### TLS and the cluster CA

On first start the server makes a CA and a server certificate and keeps them in `~/.fieldgraph/server`:

| File | Content |
| --- | --- |
| `ca.pem` | The CA certificate. Clients and nodes trust it through `FG_CA`, else `~/.fieldgraph/ca.pem`. |
| `ca-key.pem` | The CA key (mode 0600). Signs the server certificate and each node's data-port certificate. |
| `cert.pem`, `key.pem` | The server certificate, valid for `$FG_HOST` and `127.0.0.1`, and its key. |
| `coordinator-id` | This host's coordinator id, so a restarted server re-takes its own live lease. |

Every connection is TLS, and the client checks the server's name. Dial the coordinator with the `FG_HOST` value it had when the CA was made, or with `127.0.0.1` on the coordinator host itself. `localhost` can resolve to `::1` and be refused by an IPv4 listener; prefer `127.0.0.1`. The certificate is made once: changing `FG_HOST` later has no effect. To change the name, stop the server cleanly, delete `~/.fieldgraph/server`, start it again, and give every client and node the new `ca.pem` (or a new join URI). A client holding the old CA fails with `invalid peer certificate: BadSignature`.

When a node connects, the server issues it a certificate signed by the same CA for the IP address it sees the node at. The node serves its data port with that certificate and presents it when it joins projects, so other nodes and clients reach data ports with the same trust.

### The store lease

One coordinator owns a store. `fg cluster server` takes the lease `<store>/_coordinator.lock` by conditional create, then renews it every 10 s by a conditional replace at the version it last wrote. It stops committing once 25 s (TTL 30 s minus a 5 s margin) pass without a renewal. The lock is JSON:

```json
{"coordinator_id":"18f177d93824631c-33f3aa","host":"","addr":"127.0.0.1:44531","pid":3404714,
 "started_at":1797349501131113,"renewed_at":1797349501131113,"ttl_s":30}
```

`host` is the `HOSTNAME` environment variable, which non-interactive shells often leave unexported, so it is often empty. Times are microseconds since the epoch.

| Situation | Result |
| --- | --- |
| No lock, or a released one | The server takes it. |
| A live lock of another coordinator id | `permission denied: the store is owned by coordinator <id> on <host> (<addr>)` and exit 1. |
| A live lock with this host's own coordinator id | Taken again (a restart after a crash on the same `HOME`). |
| An expired lock | Taken. |
| `--force-takeover` | Taken. The old server's next renewal fails; it exits with `the store lease was taken over`, and its nodes exit with it. |

On S3-compatible stores the conditional writes use `If-None-Match`/`If-Match` ETags. The local file system has no conditional replace, so there a renewal reads the lock first and a displaced holder stops at its next renewal. Only `fg cluster server` takes this lease; local mode uses `host.lock` instead. Projects under the cluster root are not leased, so do not open a cluster project's directory in local mode while the coordinator runs.

### Store layout

```text
<store>/
├── _coordinator.lock           store lease
├── _catalog/
│   ├── catalog.sqlite          cluster catalog (local stores; see "Catalogs")
│   └── snapshot.sqlite.zst     its latest snapshot
├── _commits/<seq>.cbor         catalog commits since that snapshot
├── <project>/                  a project of the default organization
│   ├── _fieldgraph.json        {"layout": 5, "project": "<project>"}
│   ├── _catalog/  _commits/    the project's own catalog, as above
│   └── groups/  edges/  blobs/ table data
└── _org/<org>/<project>/       a project of organization <org>
```

The cluster catalog holds tokens, `fg store set` rows and the `fg.projects` list. Each project has its own coordinator and catalog under its own root.

### Catalog snapshots and recovery

Every `--snapshot-interval`, and once more on a clean stop, the server snapshots each catalog that changed since its last snapshot (the cluster catalog and every open project's): `VACUUM INTO` a temporary file while holding that catalog's commit lock, zstd-compress it, upload it to `_catalog/snapshot.sqlite.zst` (one file, replaced each time), then delete the `_commits/` entries before the snapshot. A failed snapshot prints `fg server: snapshot failed: ...` and the next tick tries again.

When a catalog is opened and its local SQLite file does not exist, it is restored from `snapshot.sqlite.zst` and the newer `_commits/` are replayed. On every server start, the cluster catalog and each project found at the top of the store replay any `_commits/` newer than the local catalog and record a new epoch. Projects under `_org/` are restored when first used.

What the store carries and what it does not:

| State | Where | Recovered on a fresh host |
| --- | --- | --- |
| Tokens, store rows, projects list | cluster catalog | Yes |
| Jobs, tables, secrets (sealed) | project catalogs | Yes |
| CA, server key, coordinator id | `~/.fieldgraph/server` | No: a new CA is made |
| Seal key | `~/.config/fieldgraph/seal.key` | No: sealed secrets stop opening |

To move a coordinator to a new host: stop the old one cleanly (or wait 30 s after it dies, or use `--force-takeover`), copy `~/.fieldgraph/server` and the seal key to the new host, then start `fg cluster server` with the same `--store`. Without the CA directory, clients and nodes need the new `ca.pem`; without the seal key, `fg run` fails preflight on every secret until each is set again.

Code: crates/fg/src/server.rs, crates/fg/src/tls.rs, crates/fg-store/src/lease.rs, crates/fg-store/src/fleet.rs, crates/fg-coordinator/src/catalog.rs

## Projects on a cluster

A cluster serves many projects. Each project gets its own coordinator over its own store root, opened when a client or node first names it:

| Client token | Project key | Store root |
| --- | --- | --- |
| No organization, or no tokens at all | `<name>` | `<store>/<name>` |
| Organization `<org>` | `<org>/<name>` | `<store>/_org/<org>/<name>` |

A project name is non-empty, does not start with `_` or `.`, and contains no `/` or `\`. Opening a project records it in `fg.projects` (columns `name`, `org`, `store`, `created`, `opened`). A new project answers its first client once every listening node has joined it, or after one node-lease TTL, so the first run's preflight sees the whole fleet.

On a cluster the coordinator decides the store root: the `store=` argument of `fg.project(...)` and the `store =` of `project(...)` in a `.trun` are ignored. `fg run`, `fg plan` and the other lane commands take the project from `--project`, `FG_PROJECT` or the `fg.toml` profile, else `default`; they do not use the name in the `.trun`'s `project(...)` declaration.

`fg project rm NAME` removes a project: it refuses while the project has a running job, deletes its `fg.projects` row, stops its coordinator and, for a local store, deletes its directory. Objects in an `s3://` store are left in place. Run it without `--project` (the cluster catalog lists every project) or with `--project NAME`. Without `--project` it matches by name only, whatever the organization.

Code: crates/fg/src/projects.rs, crates/fg/src/fleet.rs, crates/fg-coordinator/src/admin.rs

## Adding nodes

### Node requirements

| Requirement | Why |
| --- | --- |
| The same Fieldgraph version as the coordinator | A node whose version differs is never given work. |
| Linux 5.3 or later, `/proc` mounted | Workers are watched through `pidfd_open` and `/proc`. |
| `uv` on `PATH` | Worker environments are built with uv. |
| A Python that imports `fieldgraph` | Workers run `<python> -m fieldgraph.worker`. The interpreter is `FG_PYTHON`, else `$VIRTUAL_ENV/bin/python3`, else the nearest `.venv/bin/python3` or `python/.venv/bin/python3` above the working directory or the `fg` binary, else `python3`. |
| Access to the store | The node reads and writes table data itself (next table). |
| Network | The node reaches the coordinator's node port. Other nodes and clients that call actors reach the node's data port, which listens on an ephemeral port at the IP address the coordinator sees the node at; a node behind NAT cannot bind that address and serves no project. |

The node opens each project under `FG_STORE` if set, else under the coordinator's `--store` string. For a node on another machine the store must therefore be an object store (with the `AWS_*` variables set on the node) or a shared file system mounted at the same path. A local path that exists only on the coordinator host gives the node an empty directory of its own, and its writes never reach the coordinator.

`fg cluster node --check` prints each missing host dependency as `missing: ...` and exits 1 if any is missing:

```sh
$ fg cluster node --check
missing: uv: not found on PATH; worker environments are built with uv
```

Only a portable release build of `fg` runs on another machine. Debug builds link `target/debug/libfg_deps_dylib.so` and the toolchain's `libstd` by absolute path, and Nix-built binaries use a `/nix/store` loader, so neither runs on a host without that exact Nix store. This repository has no recipe for a portable release binary (see [known-issues.md](known-issues.md)).

### Connecting with `--connect`

```sh
FG_CA=/path/to/ca.pem FG_TOKEN=<node token> FG_STORE=s3://bucket/fieldgraph \
  fg cluster node --connect coord.example.net:7701
```

`--connect` falls back to `FG_CLUSTER`, but in a normal setup that variable names the client port, so always pass the node address explicitly. `FG_TOKEN` must hold a node token once the cluster has any token; before that, any node may join.

| Option | Meaning |
| --- | --- |
| `--connect <addr>` | The coordinator's node address (`FG_CLUSTER` if absent). |
| `--policy <file>` | A JSON node policy file (below). The help text calls it a "scheduling policy label", but the value is a path. |
| `--memory <size>` | Parsed but ignored: the memory budget comes from the host (see [Node resources](#node-resources-and-memory-enforcement)). |
| `--runtime <name>` | Parsed but ignored: workers always run as plain processes, and nodes report runtime `process`. |
| `--check` | Check host dependencies and exit. |

| Environment | Meaning |
| --- | --- |
| `FG_CA` | CA file; default `~/.fieldgraph/ca.pem`. |
| `FG_TOKEN` | Node token secret. |
| `FG_STORE` | Store root for project data; default the coordinator's `--store`. |
| `FG_HOST` | The node's name in `fg.nodes`, `fg cluster rm` and worker `hosts` patterns; default the kernel host name. |
| `FG_PYTHON` | Worker interpreter (see above). |
| `CUDA_VISIBLE_DEVICES` | Narrows the GPUs the node offers. |
| `AWS_*` | Store credentials. |

The node policy file is `{"ops": [...], "env": [...]}`, both lists of strings and both optional. `ops` lists the ops this node runs, as `name` or `name@<op key>`; a lease for any other op fails with `op <name>: this host's node policy does not list it`. `env` lists the environment variables workers keep: with it, workers see only the listed variables plus `PATH`, `HOME`, `USER`, `LOGNAME`, `SHELL`, `LANG`, `TERM`, `TMPDIR`, `TZ` and variables starting with `LC_`, `XDG_`, `UV_`, `PYTHON`, `VIRTUAL_ENV`, `CUDA_`, `LD_LIBRARY_PATH`, `NIX_LD` or `FG_`. Whatever the policy, workers on a cluster node never see variables starting with `AWS_`, `AZURE_`, `GOOGLE_`, `FG_STORE`, `FG_TOKEN` or `FG_SEAL_KEY`. A malformed file fails before the node connects.

### Joining with a join URI

A join URI carries everything a node needs: the token, the node address and a pin of the CA key.

```text
fg-join:<token>@<nodes address>/<CA pin>
fg-join:tok-2810e1f710152b8e.6436…@coord.example.net:7701/n_3ddEr0Yu1rp3yV-Tba1ZI9e9nAc7azwRQfNuQLFJA
```

`fg cluster token` prints one; it needs an owner token once tokens exist. In a cluster with tokens, every call mints a new node token for the URI; in a cluster without tokens the token part is empty. The address is the node listener's, or `$FG_HOST:<port>` when the server listens on `0.0.0.0`. The pin is the base64url SHA-256 of the CA certificate's public key info.

```sh
fg cluster node join 'fg-join:tok-…@coord.example.net:7701/n_3ddEr0…'
```

`join` connects to the address, accepts the server only if its chain contains a CA with the pinned key that signed the server certificate (the server name is still checked), saves that CA as `~/.fieldgraph/ca.pem`, and joins with the URI's token. It takes no other options: `--policy` and the rest belong to `fg cluster node` itself. Peers and later commands on that host find the CA there.

### What a running node does

A node opens one link to the node port and asks for the cluster's projects. The server answers with the node's data-port identity (certificate, key, its IP address, the store root) and then each open project's key, and later each newly opened one. The node serves every project, whatever its organization, over a link of its own, with a working directory `~/.cache/fieldgraph/node/<project>` (always under `$HOME`, not `XDG_CACHE_HOME`) and a data port on an ephemeral port at its IP address. A project whose link ends is joined again; one that fails is reported as `fg node: project <name>: <error>` and left. The node exits when the coordinator goes away or when a project drains it.

### Adding a node over SSH

```sh
FG_CA=~/.fieldgraph/server/ca.pem FG_TOKEN=<owner token> \
  fg cluster add ssh://user@gpu-1.example.net:22 --cluster 127.0.0.1:7700
```

The target must be `ssh://[user@]host[:port]`; a bare `user@host` (as the help text suggests) is rejected with `a target is ssh://[user@]host[:port], not "user@host"`. `--cluster`/`FG_CLUSTER` is the client address, and `FG_TOKEN` must be an owner token once tokens exist. `ssh` runs with the user's own configuration (keys, `known_hosts`) and the options `-o BatchMode=yes -o ServerAliveInterval=5 -o ExitOnForwardFailure=yes`.

The command:

1. Asks the coordinator for a join URI (minting a node token when the cluster has tokens).
2. Runs on the remote host, with `$HOME/.local/bin` first on `PATH`: `command -v uv >/dev/null || curl -LsSf https://astral.sh/uv/install.sh | sh`, then looks for an `fg` executable on `PATH`.
3. If none is found, streams the local `fg` binary over SSH to `~/.local/bin/fg.part`, makes it executable and renames it to `~/.local/bin/fg`. An `fg` already on the remote `PATH` is kept, whatever its version.
4. Starts a detached copy of itself in its own process group (the "keeper", with the join URI in `FG_TUNNEL`), whose stderr is appended to `~/.fieldgraph/cluster-add.log` on the local machine, and returns.

The keeper runs `ssh -R 127.0.0.1:0:<nodes address> <target>`. ssh allocates a port on the remote loopback that forwards, through the local machine, to the coordinator's node address; the keeper sends that port to the remote script, which runs the node against `127.0.0.1:<port>`. When the SSH session ends with success (the node was drained) the keeper exits. Otherwise it reconnects with a backoff of 1 s doubling to 30 s, resets its failure count after any connection that lasted over 60 s, and gives up after 30 consecutive failures with `<host> unreachable 30 times`.

Limits of `fg cluster add` in this checkout:

- The remote script runs `fg node join`, but this CLI has no top-level `node` command (`fg cluster node join` is the command), so the remote node exits with `unrecognized subcommand 'node'` and the keeper retries until it gives up. See [known-issues.md](known-issues.md).
- It copies the local binary, so it needs a portable build (see [Node requirements](#node-requirements)).
- It installs `uv` and `fg` only: the remote host still needs a Python that imports `fieldgraph`, and store credentials, which nothing forwards.
- The coordinator sees a tunneled node at the address of the machine that ran `fg cluster add` (`127.0.0.1` when that is the coordinator host), so the node's data port listens on the remote host's loopback, where other nodes and clients cannot dial it (unverified in a multi-host run).

### Removing and draining nodes

```sh
fg cluster rm gpu-1 --project demo
```

`fg cluster rm NODE` takes the node's name as `fg.nodes` shows it (`FG_HOST` or the host name) and must reach a project the node serves; without `--project` it reaches the cluster's own coordinator, which serves no nodes, and fails with `not found: node "gpu-1"`. It:

1. marks the node draining, so it gets no new leases;
2. moves the node's held work to other nodes;
3. revokes the token the node joined with, unless another connected node joined with the same token;
4. tells the node to drain: it finishes its running leases, then the whole `fg cluster node` process exits with status 0.

The node's row stays in `fg.nodes` with `alive = false`. A killed node needs no command: its links close and the coordinator places its work elsewhere.

### Manual workers

```sh
FG_TOKEN=<node token> fg worker start gpu_pool --connect coord.example.net:7701
```

`fg worker start NAME` runs a node labelled `worker:NAME`. It keeps one Python worker named `NAME` running in each project it serves and accepts only leases whose worker set includes `NAME`. `--connect` (or `FG_CLUSTER`) is required and is the node address. `fg worker scale NAME COUNT --project P` asks every node of project P to run COUNT processes of worker NAME; `fg worker stop NAME --project P` scales it to 0, which also makes a `fg worker start NAME` node drain and exit. Stopping fails with `worker "NAME" is held by job <job>` while a job of that project uses the worker.

Code: crates/fg/src/server.rs, crates/fg/src/projects.rs, crates/fg/src/ssh.rs, crates/fg-coordinator/src/groups.rs, crates/fg-node/src/env.rs

## Connecting clients

The CLI chooses cluster mode when `--cluster` or `FG_CLUSTER` is set, or when the `fg.toml` profile named by `--profile`/`FG_PROFILE` sets `cluster`. `--cluster` and `--store` conflict; when a profile sets both, the cluster wins. Flags and environment variables win over the profile.

```sh
export FG_CLUSTER=coord.example.net:7700      # client address; no scheme
export FG_CA=~/fieldgraph/ca.pem               # else ~/.fieldgraph/ca.pem
export FG_TOKEN=tok-…                          # once the cluster has tokens
export FG_PROJECT=demo
fg run pipeline.trun
```

```toml
[profiles.prod]
cluster = "coord.example.net:7700"
project = "demo"
```

Commands act on a project or on the cluster:

| Scope | Commands | Effect of `--project` |
| --- | --- | --- |
| Cluster | `fg token create/revoke`, `fg store set/ls/unset`, `fg cluster doctor` | Ignored |
| Project | everything else | Selects the project; without it, the command reaches the cluster's own coordinator, which holds tokens, stores and `fg.projects` but no nodes, jobs or tables |

From Python, pass the client address explicitly; the Python client does not read `FG_CLUSTER`:

```python
import fieldgraph as fg

p = fg.project("demo", cluster="coord.example.net:7700")
p.sql(None, "SELECT id, host, alive FROM fg.nodes").to_pylist()
```

Before connecting, the client checks that `FG_CA` or `~/.fieldgraph/ca.pem` exists and raises `ValueError: cluster '<addr>': no CA at <path> (FG_CA or ~/.fieldgraph/ca.pem)` if not. It presents `FG_TOKEN` from the environment; a cluster with tokens refuses a client without one with `fieldgraph.project.PermissionDenied: ... this cluster needs a token: set FG_TOKEN`. `store=` is ignored on a cluster.

Code: crates/fg/src/main.rs, crates/fg-embed/src/client.rs, crates/fg-link/src/carrier_tcp.rs, python/fieldgraph/project.py

## Access control

A cluster with no tokens is open: every client acts as an owner and any node may join. Creating the first token switches the cluster to token mode for every new connection. Create an owner token first: once any token exists, only an owner token may create tokens, so a cluster whose first token is a client or node token can never get an owner token.

A token secret has the form `tok-<16 hex>.<64 hex>`; the part before the dot is its id. The catalog stores only the SHA-256 of the secret, so the secret is shown once, at creation. No command lists tokens, so keep the ids. A token is checked when a connection opens; revoking it refuses new connections, while connections already open stay open.

```sh
fg token create --owner --json            # {"id":"tok-…","secret":"tok-….…"}
fg token create --org acme --json         # a client token of organization acme
fg token create --node --hosts 'gpu-*' --policy node-policy.json --json
fg token revoke tok-cc2b66ae47189f7a
```

| `fg token create` option | Meaning |
| --- | --- |
| (none) | A client token. |
| `--owner` | An owner token. Takes no `--org`. |
| `--node` | A node token. Conflicts with `--owner`. |
| `--org <org>` | The token's organization (client and node tokens). |
| `--hosts <p1,p2>` | Host patterns, `*` matching any run of characters (node tokens only). |
| `--policy <file>` | A policy file in the node policy format (node tokens only). |

`fg token create` prints `{"id": …, "secret": …}` as JSON with or without `--json`. `fg token revoke ID` fails with `not found` for an unknown id and `is already revoked` for a revoked one.

What each kind may do, as enforced in this checkout:

| Kind | May |
| --- | --- |
| Owner | Everything, including `fg token create/revoke`, `fg cluster token` and `fg cluster update`. |
| Client | Everything except those four commands, which fail with `token <id> may not Admin`. |
| Node | Connect to the node port. A client or owner token there fails with `token <id> is not a node token: a node joins with a node token`. |

### Organizations

A client token's organization chooses where its projects live: the project `demo` of a token in organization `acme` is `acme/demo`, stored under `<store>/_org/acme/demo`, and is a different project from the `demo` of a token without organization (key `demo`, organization `local`). This namespacing is the only organization boundary the code enforces.

Not enforced in this checkout (see [known-issues.md](known-issues.md)):

- A node serves the projects of every organization, whatever its token's `--org`, `--hosts` or `--policy`; only a node's own `--policy` file restricts it.
- Any token may list every project of every organization with `fg sql "SELECT * FROM fg.projects"` (no `--project`), and remove any of them with `fg project rm`.
- Any token may set secrets and stores, remove nodes, scale workers and run `fg cluster doctor`.
- There is no table sharing across projects or organizations: `fg project` has only `rm`, and SQL reads only the connected project's tables.

Code: crates/fg-store/src/auth.rs, crates/fg-coordinator/src/admin.rs, crates/fg-coordinator/src/preflight.rs, crates/fg-coordinator/src/server.rs, crates/fg/src/projects.rs

## Secrets

```sh
printf '%s' "$HF_TOKEN" | fg secret set HF_TOKEN --project demo
fg secret rm HF_TOKEN --project demo
```

`fg secret set NAME` reads the value from stdin, drops trailing newlines, seals it and stores it in the catalog of the project it connects to; setting it again stores a new version. Give the project that uses the secret: a secret set without `--project` lands in the cluster catalog, which no job reads. `fg secret rm NAME` fails with `not found: "NAME" is not set` for an unknown name. In local mode the same commands work against the local store.

A `.tlane` reads a secret by name:

```tlane
let hf_token = secret("HF_TOKEN")
```

The name enters the op key; the value does not, so changing a secret does not invalidate cached results. When a job starts, the coordinator unseals the secrets the job's ops use and sends them with each lease; the node puts each value in place of its `secret(...)` parameter before calling the op.

Sealing uses ChaCha20-Poly1305 with a fresh random 12-byte nonce per value, under a 32-byte key read from `FG_SEAL_KEY_FILE`, else `$XDG_CONFIG_HOME/fieldgraph/seal.key`, else `~/.config/fieldgraph/seal.key`, on the coordinator host (or the local-mode host). A missing key file is created with mode 0600 when first needed. The key never enters the store or its snapshots: back it up with `~/.fieldgraph/server`. Join URIs carry no key either.

Preflight checks secrets before a job starts. A secret that is missing, or that does not open with this coordinator's key, fails the run:

```text
fg: preflight: secret "API_KEY" is not set, or does not open with this cluster's key
```

`fg cluster doctor` reports how many secrets open, but only for the cluster catalog, not for projects (see [Health and operations](#health-and-operations)).

Code: crates/fg-coordinator/src/admin.rs, crates/fg-store/src/seal.rs, crates/fg-coordinator/src/preflight.rs, crates/fg-node/src/calls.rs

## Object stores and catalogs

### Store URIs

| Form | Example | Notes |
| --- | --- | --- |
| Local path | `/srv/fieldgraph`, `./store` | Created if missing; canonicalized. |
| `file://` | `file:///srv/fieldgraph` | Same as a path. |
| `s3://bucket[/prefix]` | `s3://fg-data/prod` | Amazon S3 and S3-compatible stores (Cloudflare R2, MinIO, …) through `AWS_*` settings. |

Every other scheme is refused when the store opens, for example `store gs://bucket/x: unknown scheme gs`. There is no Google Cloud Storage, Azure or HTTP store, and no `r2://` scheme: reach R2 through `s3://` with its endpoint.

### Credentials and endpoints

When a store opens, every environment variable starting with `AWS_`, `GOOGLE_` or `AZURE_` is lowercased and passed to the object store client as a configuration key. Unknown keys are ignored. Common settings:

| Variable | Use |
| --- | --- |
| `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN` | Credentials. |
| `AWS_REGION` | Region (`auto` for R2 (unverified)). |
| `AWS_ENDPOINT` | Endpoint of an S3-compatible store, for example `https://<account-id>.r2.cloudflarestorage.com`. |
| `AWS_ALLOW_HTTP` | `true` to allow a plain-HTTP endpoint (local MinIO or moto). |

The client uses a 2 s connect timeout and 3 retries, and treats an unanswered store as an outage: a request keeps retrying for about 15 s before it fails. Store leases need conditional writes (ETag `If-Match`/`If-None-Match`), which the S3 client uses by default. Every process that opens the store needs these variables: the coordinator, every node and every local-mode client.

```sh
export AWS_ENDPOINT=https://<account-id>.r2.cloudflarestorage.com
export AWS_REGION=auto
export AWS_ACCESS_KEY_ID=… AWS_SECRET_ACCESS_KEY=…
fg cluster server --store s3://fg-data/prod
```

### Catalogs

The catalog is SQLite. Its location depends on the store:

| Store | Catalog file | Also there |
| --- | --- | --- |
| Local path | `<store>/_catalog/catalog.sqlite` | `host.lock` (local mode) |
| `s3://` | `$XDG_CACHE_HOME/fieldgraph/<hash>/catalog.sqlite` (default `~/.cache/fieldgraph/<hash>/`) | `ranges/`, a disk cache of object byte ranges capped by `FG_DISK_CACHE` (default 10 GiB) |

`<hash>` is a 16-hex-digit hash of the store URI together with every environment variable whose name contains `ENDPOINT`, so changing `AWS_ENDPOINT` points the same URI at a different cache directory. A host with no catalog file restores it from the store's `_catalog/snapshot.sqlite.zst` and replays `_commits/` (see [Catalog snapshots and recovery](#catalog-snapshots-and-recovery)). Nodes open project catalogs the same way, from the same store.

`FG_CATALOG` is not read, and there is no Postgres catalog: the code carries a Postgres schema file but no code opens one.

### Store rows: `fg store set`, `ls`, `unset`

The cluster catalog keeps a list of extra stores, keyed by organization and target. In this checkout the list is used only by `fg store ls` and by the store probe of `fg cluster doctor`; no table is written to these stores.

```sh
printf '%s' "$SECRET" | fg store set s3://bucket/prefix --endpoint https://… --region auto \
  --access-key AKIA… --secret-key-stdin --default
fg store ls
fg store unset s3://bucket/prefix
```

| Option | Meaning |
| --- | --- |
| `<target>` | The store URI. |
| `--org <org>` | The organization the row belongs to (default `local`); also filters `ls` and selects the row for `unset`. |
| `--role <name>` | Stored as the target in place of the URI, which is then dropped. |
| `--endpoint`, `--region`, `--access-key` | Stored in the row and used as `aws_endpoint`, `aws_region`, `aws_access_key_id` by the doctor probe. |
| `--secret-key-stdin` | Read the secret key from stdin and store it sealed. |
| `--allow-http` | Allow a plain-HTTP endpoint. |
| `--default` | Mark the row as the default. |

`fg store ls` prints a JSON array of `{"org", "target", "endpoint", "region", "access_key", "secret", "allow_http", "default"}`, where `secret` is whether a sealed secret key is stored.

### Per-table and fallback stores

A `.trun` `storage <table>(store = "...")` clause, and an append that carries a store, record a location on the table's catalog row. The coordinator checks that the location opens and resolves relative paths against the `.trun` directory; the Python client rejects relative paths on a cluster. Nodes do not read the recorded location in this checkout: table data goes to the project store.

`project(..., fallback = "s3://org-prod@2026-12-05")` parses, but `fg run` refuses it with `fallback store runtime reads are not yet supported`.

Code: crates/fg-embed/src/config.rs, crates/fg-store/src/objstore.rs, crates/fg-store/src/fleet.rs, crates/fg-coordinator/src/admin.rs, crates/fg-coordinator/src/gc.rs, crates/fg-embed/src/lane.rs

## Worker placement and resources

### Worker clauses

A `.trun` assigns ops to worker pools with `worker` clauses (syntax in [trun.md](trun.md)):

```tlane
worker gpu_pool(
  ops   = [transcribe, embed],
  vram  = 24GB,
  ram   = 32GB,
  cpu   = 4,
  count = 2,
  hosts = ["gpu-*"],
)
worker cpu_pool(ops = [normalize], cpu = 0.5, ram = 512MB, count = 4)
```

| Key | Default | Meaning |
| --- | --- | --- |
| `ops` | catch-all | Ops this pool runs: a list, or omitted / `"*"` for the one catch-all pool. |
| `cpu` | `1` | CPUs per process. |
| `ram` | none | Memory per process; the node kills a process tree that exceeds it. |
| `vram` | none | Marks the pool as GPU: each process needs one whole GPU. The node passes the size to workers as `FG_VRAM_BYTES`; placement does not compare it with the GPU's memory. |
| `count` | `1` | Processes. |
| `hosts` | any | Node-name patterns, `*` matching any run of characters. |

`gpu =`, `memory =` and `env =` are errors in a `worker` clause (use `vram`, `ram`, and PEP 723 headers in the op files). Placement options never enter op keys.

### Placement

Each node offers its CPUs, GPUs and memory minus what its current leases need, plus its labels: its name (`FG_HOST` or the host name) and, for a manual worker, `worker:<name>`. A lease's pools fit a node when:

- the node runs the coordinator's exact version;
- every pool's `hosts` list is empty or one of its patterns matches a label;
- a `worker:<name>` node is used only by leases that include pool `<name>`;
- the summed `cpu × count`, `gpu × count` and `ram × count` fit what the node offers.

Among the nodes that fit, the one holding the fewest leases is chosen. Preflight checks every pool before a job starts:

| Finding | Result |
| --- | --- |
| No node is connected | Warning only; the job waits for nodes. |
| No connected node could ever admit the pool (for example no name matches `hosts`) | The run fails: `preflight: worker "w" needs cpu 1, gpu 0, memory "", hosts ["gpu-*"]: no node has that`. |
| Admitting nodes exist but none is large enough | The job waits. `fg.workers` shows the pool with status `waiting` and a reason such as `gpu: needs 1, the largest node has 0` or `memory: needs 64GB, the largest node has 16.8GB`. |

A waiting job starts when a large enough node joins; cancel it with `fg job cancel` otherwise.

### Ops without a worker clause

An op no `worker` clause lists runs on implicit workers sized by its profile, set with `tune <op>(profile = "io" | "cpu" | "gpu")`; without one the profile is `gpu` on a node with GPUs and `cpu` otherwise.

| Profile | Processes per node | Memory cap per process |
| --- | --- | --- |
| `io` | `2 × CPUs`, at most 128 | 2 GiB, or the budget divided by processes if smaller |
| `cpu` | CPUs | 4 GiB, or the budget divided by processes if smaller |
| `gpu` | GPUs (an error on a node without GPUs) | the budget divided by GPUs |

The node sets `OMP_NUM_THREADS`, `MKL_NUM_THREADS`, `OPENBLAS_NUM_THREADS`, `NUMEXPR_NUM_THREADS` and `RAYON_NUM_THREADS` to the CPUs per process (at least 1) for these workers and for pool workers with `cpu <= 1` and no GPU.

### Node resources and memory enforcement

| Resource | Source |
| --- | --- |
| CPUs | Available parallelism, lowered to the tightest cgroup CPU quota of the node's cgroup and its ancestors (v1 `cpu.cfs_quota_us`/`cpu.cfs_period_us`, v2 `cpu.max`), fractional. |
| Memory | `MemTotal`, lowered to the tightest `memory.max` (v2) or `memory.limit_in_bytes` (v1) of the cgroup and its ancestors. |
| GPUs | Entries in `/proc/driver/nvidia/gpus`, limited by `CUDA_VISIBLE_DEVICES` (counting up to the first empty or negative entry). |
| Memory budget | The memory figure above (`--memory` is ignored). |

`fg cluster nodes` shows `cpu`, `gpu`, `memory` and `budget` as the node reported them.

Every 250 ms the node sums the resident memory of each worker's process tree. A worker over its `ram` is killed; while the total exceeds the budget, the largest remaining worker is killed. A killed call is recorded with error type `OutOfMemory` and retried by the usual split/retry path. When memory, temporary disk or the upload queue passes 80% of its limit, the node starts no new calls until it drops back. Enforcement watches processes and needs no writable cgroup; when the node finds none it prints `INFO no writable cgroup: ram= is enforced by watching worker process trees`.

Workers inherit the node's environment, including `CUDA_VISIBLE_DEVICES`: the node does not assign devices to individual workers, so give each node the devices it should use. Idle GPU workers exit after 15 s so their memory is freed (`FG_GPU_WORKER_IDLE_MS`; `FG_WORKER_IDLE_MS` sets the general idle timeout, and caps the GPU default when lower).

Code: crates/fg-lane/src/deploy.rs, crates/fg-coordinator/src/placement.rs, crates/fg-coordinator/src/preflight.rs, crates/fg-node/src/host.rs, crates/fg-node/src/budget.rs, crates/fg-node/src/gpu.rs

## Health and operations

| Command | Scope | What it does |
| --- | --- | --- |
| `fg cluster nodes --project P` | project | `SELECT id, host, alive, cpu, gpu, memory, budget, version, started, labels FROM fg.nodes`. Without `--project` it is empty. |
| `fg cluster top --project P` | project | Live workers grouped by status (`status`, `workers`, `hosts`); refreshes every 2 s on a terminal. The optional job argument is ignored. |
| `fg cluster doctor` | cluster | Health checks (below). |
| `fg cluster token` | cluster | Prints a join URI (owner). |
| `fg cluster rm NODE --project P` | project | Drains and removes a node. |
| `fg cluster update VERSION` | any | Upgrades coordinator and nodes (owner; below). |
| `fg worker scale NAME N`, `fg worker stop NAME` | project | Scale a worker pool on every node. |
| `fg project rm NAME` | cluster or project | Remove a project. |
| `fg store gc --cache --project P` | project | Ask every node of P to delete its unused temporary files and worker environments. |

`--json` prints view commands as one JSON array. `fg.nodes` keeps a row for each node that ever joined the project; `alive` tells whether it is connected. `fg.workers` lists worker processes with `name`, `host`, `status`, `reason`, `cpu`, `gpu` and `memory`. See [sql.md](sql.md) for the system tables.

### `fg cluster doctor`

```text
ok store: 1 store(s) answer
ok coordinator: serves the project (round 0)
ok secret: 0 secret(s) open
ok tls: 0 node(s) connected over mutual TLS
ok cgroup: nodes over their memory budget: []
ok disk: 158620 MiB free in /tmp
ok stale commits: none
ok orphaned caches: 0 cache file(s) of no op (gc removes them)
```

| Check | Fails when |
| --- | --- |
| `store` | The cluster store, or any `fg store set` row, does not answer a probe within 5 s. |
| `coordinator` | The coordinator is closed. |
| `secret` | Some sealed secrets do not open with the seal key. |
| `tls` | Never; reports connected nodes. |
| `cgroup` | A node uses more than its memory budget. |
| `disk` | The coordinator host's temporary directory has under 1 GiB free. |
| `stale commits` | A running job has gone 60 s without a commit. |
| `orphaned caches` | Never; counts cache files of ops the catalog no longer has. |

Failing checks print `FAIL`; the command exits 1 if any check fails, and `--json` prints `[{"name", "ok", "detail"}, …]`. `fg cluster doctor` always runs against the cluster's own coordinator, whatever `--project` says, so the `secret`, `tls`, `cgroup` and `stale commits` checks see the cluster catalog and no nodes or jobs. For a project's nodes and workers use `fg cluster nodes` and `fg cluster top` with `--project`.

### `fg cluster update`

`fg cluster update VERSION` (owner only) runs `uv tool install --force <requirement>` on the coordinator host, where the requirement is `fieldgraph` for `latest`, the argument itself for a wheel path (ending in `.whl` or containing `/`), and `fieldgraph==VERSION` otherwise. It runs the installed `fg --version` and prints `{"version": <installed>, "coordinator": <running>}`. If the versions differ, it tells every node, stops cleanly and re-executes the installed `fg` with its original arguments on the same addresses. Each node, once its links end, installs the same requirement, waits up to 120 s for the coordinator's node address to accept connections, and re-executes itself. Each install may take up to 600 s, and `uv` must be on `PATH` everywhere. The `fieldgraph` package built from `python/pyproject.toml` declares no `fg` executable, so `uv tool install` provides no `fg` to run (unverified: not run here).

### Logs and state on disk

| What | Where |
| --- | --- |
| Coordinator messages | stderr of `fg cluster server` (`fg server: ...`) |
| Node messages | stderr of `fg cluster node` (`fg node: project ...`, `INFO ...`) |
| `fg cluster add` keepers and the nodes they run | `~/.fieldgraph/cluster-add.log` on the machine that ran `fg cluster add` |
| Job and op logs | `fg.logs`; see [ops.md](ops.md) |
| Coordinator CA, keys, id | `~/.fieldgraph/server/` |
| Seal key | `~/.config/fieldgraph/seal.key` |
| Node working directories | `~/.cache/fieldgraph/node/<project>/` |
| CA saved by `fg cluster node join` | `~/.fieldgraph/ca.pem` |

### Troubleshooting

| Message | Cause |
| --- | --- |
| `CA <path>: No such file or directory` | No `FG_CA` and no `~/.fieldgraph/ca.pem`. |
| `link: invalid peer certificate: BadSignature` | The coordinator made a new CA; fetch the new `ca.pem`. |
| `link: Connection refused` | Wrong address or port, or `localhost` resolving to `::1`. |
| `permission denied: this cluster needs a token: set FG_TOKEN` | The cluster has tokens and none was presented. |
| `token <id>: revoked` | The token was revoked (also by `fg cluster rm` for the token a node joined with). |
| `token <id> is not a node token` | A node presented a client or owner token. |
| `token <id> may not Admin` | A non-owner token ran an owner command. |
| `a cluster link starts with project/<name>, not projects` | A node was pointed at the client port. |
| `the store is owned by coordinator …` | Another coordinator holds the store lease. |
| `the store lease was taken over` | Another coordinator took the store with `--force-takeover`. |
| `preflight: secret "X" is not set, or does not open …` | Set the secret on this project, or restore the seal key. |
| `preflight: worker "w" needs … no node has that` | No node's name matches the pool's `hosts`. |
| `fg.workers` status `waiting` | No node is large enough; see the `reason` column. |

Code: crates/fg/src/views.rs, crates/fg/src/fleet.rs, crates/fg-coordinator/src/preflight.rs, crates/fg-coordinator/src/groups.rs

## Walkthrough: a coordinator and one GPU node

This sets up a coordinator on `coord.example.net` with an R2 store, and a GPU node `gpu-1` on another machine. Both machines run the same portable `fg` build.

1. Prepare the store credentials on both machines:

   ```sh
   export AWS_ENDPOINT=https://<account-id>.r2.cloudflarestorage.com
   export AWS_REGION=auto
   export AWS_ACCESS_KEY_ID=… AWS_SECRET_ACCESS_KEY=…
   ```

2. On the coordinator, set the name clients and nodes will dial before the first start, then start the server under your service manager. Open TCP 7700 (clients) and 7701 (nodes).

   ```sh
   export FG_HOST=coord.example.net
   fg cluster server --store s3://fg-data/prod
   # fg server: clients on 0.0.0.0:7700, nodes on 0.0.0.0:7701
   ```

3. On the coordinator, create the owner token at once (any client can create the first token):

   ```sh
   export FG_CA=~/.fieldgraph/server/ca.pem FG_CLUSTER=127.0.0.1:7700
   fg token create --owner --json
   export FG_TOKEN=<owner secret>
   fg cluster token
   # fg-join:tok-…@coord.example.net:7701/<pin>
   ```

4. On `gpu-1`, check the host and join. The node needs `uv`, a Python that imports `fieldgraph`, the GPU driver, and network access to `coord.example.net:7701`; the coordinator must be able to reach `gpu-1` at the address it sees, on ephemeral ports.

   ```sh
   fg cluster node --check
   ls /proc/driver/nvidia/gpus            # what the node counts as GPUs
   export FG_HOST=gpu-1 FG_PYTHON=/opt/fieldgraph/.venv/bin/python
   fg cluster node join 'fg-join:tok-…@coord.example.net:7701/<pin>'
   ```

5. On a client machine, copy the coordinator's `ca.pem`, get a client token from the owner (`fg token create --json`), and point the CLI at the cluster:

   ```sh
   export FG_CLUSTER=coord.example.net:7700 FG_CA=~/fg/ca.pem FG_TOKEN=<client secret> FG_PROJECT=demo
   fg cluster nodes
   # id     host   alive  cpu   gpu  memory  budget  version  started  labels
   # gpu-1  gpu-1  true   32.0  1.0  …       …       0.5.0    …        []
   ```

6. Pin the GPU ops to the node in the `.trun`, set the secrets they use, and run:

   ```tlane
   worker gpu_pool(ops = [embed], vram = 24GB, ram = 32GB, cpu = 4, count = 1, hosts = ["gpu-*"])
   ```

   ```sh
   printf '%s' "$HF_TOKEN" | fg secret set HF_TOKEN
   fg run pipeline.trun
   fg cluster top
   ```

7. Back up the coordinator's `~/.fieldgraph/server` and `~/.config/fieldgraph/seal.key`. To retire the node, run `fg cluster rm gpu-1`; it drains and exits, and its join token is revoked.

Code: crates/fg/src/server.rs, crates/fg/src/projects.rs

## The repository's `cluster` dev shell

`flake.nix` defines a dnvr shell `cluster` with two processes over a store inside the checkout (see [getting-started.md](getting-started.md) for starting dnvr shells; run `dnvr build` first so `target/debug/fg` exists):

| Process | Runs |
| --- | --- |
| `coordinator` | `fg cluster server --store $DNVR_ROOT/.dnvr/fg/cluster` with `HOME=$DNVR_ROOT/.dnvr/fg/coordinator` and `FG_LISTEN=127.0.0.1:7700`. It parses the `clients on …, nodes on …` line and publishes both addresses as dnvr state. |
| `node` | `fg cluster node --connect <published nodes address>` with `FG_STORE` set to the same store, under your own `HOME`. |

The shell exports `FG_CLUSTER=127.0.0.1:7700` and `FG_CA=$DNVR_ROOT/.dnvr/fg/coordinator/.fieldgraph/server/ca.pem`, so `fg` commands and `fg.project(name, cluster="127.0.0.1:7700")` reach the local cluster. Its CA, seal key (under that `HOME`) and store all live in `.dnvr/fg`; delete that directory to start over. The cluster has no tokens until you create one.

Code: flake.nix
