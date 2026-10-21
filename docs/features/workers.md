# Workers, node runtimes and transports

This page covers how `fg server`, `fg node` and worker processes run on a cluster: the
settings each process reads, how workers are placed, started and restarted, how a batch
reaches a worker, and what the deployment modes do. The semantics are in
[design.md](../design.md) §3.8, §6 and §7; this page describes the implementation in
`features/jobs` (the coordinator server), `features/workers` (the node runtime) and
`features/transport` (FGP transports).

## Processes

```
┌────────────────────┐  fg://host:port   ┌────────────────────┐
│ client (Python)    │──── TCP + TLS ───>│ fg server          │
│ fg.project(cluster)│                   │ coordinator        │
└────────────────────┘                   └─────────┬──────────┘
                                                   │ TCP + TLS: join, Lease,
                                                   │ commits, calls, Cancel
                       ┌───────────────────────────┴──────────────┐
                       v                                          v
            ┌────────────────────┐   TCP + mutual TLS  ┌────────────────────┐
            │ fg node (host a)   │<───────────────────>│ fg node (host b)   │
            │ runs leased jobs   │   relayed batches   │                    │
            └─────────┬──────────┘                     └─────────┬──────────┘
                      │ shm arena + Unix socket                  │
            ┌─────────v──────────┐                     ┌─────────v──────────┐
            │ python -m          │                     │ worker processes   │
            │ fieldgraph.worker  │                     │                    │
            └────────────────────┘                     └────────────────────┘
```

- Workers connect only to their node runtime's Unix socket. They never connect to the
  coordinator; blobs, secrets and log lines go through the node.
- A job runs on one node runtime, its home node. Batches for ops whose workers are placed
  on other machines go to that machine's node runtime, which relays them to its workers.

## Settings

The CLI is frozen (`docs/api/fieldgraph.pyi`); everything else is an environment variable.

| Variable | Read by | Meaning | Default |
| --- | --- | --- | --- |
| `FG_LISTEN` | `fg server` | Bind address for clients and nodes | `0.0.0.0:7333` |
| `FG_CATALOG` | `fg server` | Postgres URL of the catalog | SQLite in each project's store |
| `FG_STATE_DIR` | `fg server` | Directory of the cluster CA (`tls/ca.pem`) | `~/.fieldgraph/server` |
| `FG_CA` | client, `fg node` | The cluster CA (PEM file) | `~/.fieldgraph/ca.pem` |
| `FG_TOKEN` | client, `fg node` | Credentials | `~/.fieldgraph/credentials` |
| `FG_HOST_ID` | `fg node` | Host id; equal ids share memory | the host name |
| `FG_HOST_LABELS` | `fg node` | Comma-separated labels `hosts=` matches | none |
| `FG_NODE_LISTEN` | `fg node` | Data port for peer nodes | `0.0.0.0:0` |
| `FG_NODE_DIR` | `fg node` | Socket, unpacked bundles, disk cache | `~/.cache/fieldgraph/node-<host>` |
| `FG_PYTHON` | `fg node`, `fg worker` | The Python with `fieldgraph` installed | `python3` |
| `FG_CACHE_ROOT` | `fg node` | Machine cache: `<root>/uv`, `<root>/envs` | `/var/cache/fg` |
| `FG_COMMIT_INTERVAL_MS` | `fg node` | Commit interval (design §7) | `10000` |
| `FG_TRANSPORTS` | any process | Allowed transports (`shm,unix,tcp`); tests use it to force one | all |
| `FG_SHM_DIR` | any process | Where shared-memory segments live | `/dev/shm` |
| `FG_NO_CGROUP` | `fg node` | Do not wrap process workers in a cgroup | unset |
| `FG_DOCKER_SOCKET` | `fg node --runtime docker` | Docker Engine API socket | `/var/run/docker.sock` |
| `FG_KUBE_API` | `fg node --runtime k3s` | Kubernetes API server | the in-cluster service |
| `FG_PROJECT` | `fg worker`, `fg sql` | Project of the command | none |

## Placement

At `p.run` the coordinator places every worker definition before it records the job:
- The implicit `default` worker serves the ops no `p.worker` names. It runs one process
  on the home node.
- A defined worker goes to the nodes whose labels match `hosts=` (`"*"` matches any), that
  have at least `gpu` GPUs and `memory` RAM. Its `count` processes are dealt over those
  nodes, home node first.
- No match is a planning error naming the worker: "no host labelled …", "no host with
  gpu …", "no host with memory …".
- The home node is the connected node with the fewest jobs.

## Starting and restarting workers

- A node runtime starts the processes placed on it when it gets the job's `Lease`. A
  process outlives jobs: the next job of the project sends it `Assign` and reuses it.
- A process that exits while still wanted is started again, after 0.1 s doubling to 5 s.
- `fg worker NAME --connect unix://<node dir>/node.sock` starts one more process of
  `NAME` by hand. It adds to the `count` processes the node runtime starts; it is not
  restarted.
- In `process` mode each worker runs in its own cgroup when the machine delegates cgroups
  to the user (`systemd-run --user --scope` with `CPUQuota` and `MemoryMax` from `cpu=`
  and `memory=`). Without that, the limits are not enforced.

## Environments

- `env=None`: the uv env of the client project's `uv.lock` when the bundle has one, else
  the node's own `FG_PYTHON`.
- `env="<dir>"`: the uv env of `<dir>/pyproject.toml` and `<dir>/uv.lock`, relative to the
  client project. It holds third-party packages only (`uv sync --frozen
  --no-install-project --no-dev`).
- An env builds once per machine into `<root>/envs/<hash of uv.lock and Python version>`,
  from the machine's uv cache `<root>/uv`, with hard links. A file lock makes concurrent
  builds wait for the first.
- Lockfiles with path, directory, editable or git sources build under
  `<root>/projects/<project>/`, so other projects never see those packages.
- Workers in a uv env append the node's `fieldgraph` and its runtime dependencies to
  `sys.path`, after the env's own packages.
- `env="docker://<image>@sha256:<digest>"` runs that image in `docker` and `k3s` mode. In
  `process` mode the node runtime does not unpack images yet; such a worker fails to
  start with that message.

## Code bundles

- At `p.run` the client packs its project's Python source, `pyproject.toml` and `uv.lock`
  files into a tar archive with fixed metadata, so the same source gives the same hash.
  It also pickles the job's call sites (ops and constant arguments). Both are blobs.
- `Assign` names both hashes. A worker on the client's host imports from the client's
  directories; elsewhere it unpacks the bundle and imports from it.

## Transports

| Peers | Transport | How |
| --- | --- | --- |
| Same process | `direct` | Frames passed as values (test mode) |
| Same host id | `shm` | Bodies of 64 KiB and more in a `/dev/shm` segment; the Unix socket carries its name |
| Same host id, no shared memory | `unix` | Arrow IPC inline on the Unix socket |
| Different host ids | `tcp` | TLS with the cluster CA; node data ports require client certificates |

- The dialing side lists what it supports in `Hello`; the accepting side answers with the
  one it chose. `fg.workers.transport` records it per worker process.
- A receiver maps a segment and unlinks it at once; its Arrow arrays point into the
  mapping.
- QUIC and GPU-to-GPU transports are not implemented.

## Failures

- A dropped connection fails every request waiting on it.
- A batch whose worker dies is sent again to another process, or to the same slot once
  restarted, up to `retries + 1` times (at least twice). After that its rows are recorded
  in `fg.errors` as `WorkerDied`, or `OutOfMemory` when the worker's cgroup recorded an
  OOM kill.
- When a node runtime disconnects, its jobs go back to the queue. The next node to
  connect takes them under a new lease generation. Commits carrying an older generation
  are refused. The rerun skips cells already committed, and commits are idempotent by
  row key.
- `job.cancel()` reaches every node runtime. A worker running a batch of that job exits,
  and its node runtime starts it again.

## Not implemented

- Host policies (`fg node --policy`), tokens and project isolation on shared clusters.
- Fetching blobs from peers before they are durable in the store.
- Unpacking `docker://` images in `process` mode.
- Re-leasing jobs after a coordinator restart.
