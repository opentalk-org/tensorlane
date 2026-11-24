# Workers, node runtimes and transports

This page covers how `fg server`, `fg node` and worker processes run on a cluster: the
settings each process reads, how workers are placed, started and restarted, how a batch
reaches a worker, and what the deployment modes do. The semantics are in
[design.md](../design.md) §3.8, §6 and §7; this page describes the implementation in
`crates/coordinator` (the coordinator server), `crates/node` (the node runtime) and
`crates/protocol/src/transport` (FGP transports).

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
            │ fieldgraph.workers │                     │                    │
            └────────────────────┘                     └────────────────────┘
```

- Workers connect only to their node runtime: its Unix socket, or, started by hand on
  another machine, its data port. Blobs, secrets and log lines go through the node. The
  only call a worker makes to the coordinator is the certificate request of `fg worker start
  --connect fg://`.
- A job runs on one node runtime, its home node, unless it splits by partition
  ([partitions.md](partitions.md)). Batches for ops whose workers are placed on other
  machines go to that machine's node runtime, which relays them to its workers.
- A client's data goes to a node runtime too: `p.sql`,
  `fg sql`, uploads (`p.table` and `append` with file values, the code bundle) and `p.get`
  of files and values. The client asks the coordinator for a data node (`data_node`: the
  project's ready nodes in turn, each with a one-time ticket good for 60 s; with none
  connected it waits for one up to `FG_REJOIN_GRACE_MS`) and dials its
  data port with TLS, the ticket in its `Hello` instead of a certificate. The node checks
  the ticket with the coordinator (`check_ticket`), which answers with the project's store
  and catalog. Uploads wait in the node's disk cache until the client asks it to `settle`
  them, which it does before the table write or `p.run` that names them. The coordinator
  answers a client's `Fetch` with `PermissionDenied`.
- A query that reads only the catalog-backed system tables (`fg.jobs`, `fg.ops`,
  `fg.recipes`, `fg.tables`, `fg.workers`) goes to the coordinator instead (`sql`), which
  answers it from the catalog in one batch: these work with no node runtime connected.
  Any other relation (a table, a view, `fg.calls`, `fg.errors`, `fg.logs`, the fleet
  tables) sends the query to a data node.
- A client the data node does not answer within 3 s (another network) dials the
  coordinator with a `Hello` of role `relay` and a fresh ticket. The coordinator connects to
  the node that ticket is for and copies bytes both ways (`Incoming::pass_through`); the
  client's TLS session with the node runs inside them. Actor handles open their connection
  the same way (`fg_protocol::transport::node_peer`).
- Edits of editable tables (`p.table` rows, `append`, `update`, `delete`) run on the data
  node in two phases, as a job's commits do. The node writes the rows as files (an
  uncommitted Lance transaction; an upsert also deletes the rows it replaces in the same
  commit). The coordinator reserves their positions (`edit_reserve`), commits the
  transaction (`edit_commit`), records the commit and sends the edit to every node. It
  commits the next edit of the table only after that (`ProjectHost::commit_edit`): a
  node's journal of edits ignores one older than the latest it holds, so edits must reach
  it in commit order. A node that stops reading its connection holds back the table's
  next edits until the write to it fails (no timeout: a dropped message would lose the
  edit on that node). A transaction found stale is written again. The node then keeps the `_id` index up to
  date. Rows that add or widen columns travel with the commit and the coordinator writes
  them.

## Settings

The CLI is frozen (`docs/api/fieldgraph.pyi`); everything else is an environment variable.

| `fg node` flag | Meaning | Default |
| --- | --- | --- |
| `--connect fg://host:port` | The coordinator | required |
| `--runtime process\|docker\|k3s` | How workers run (below) | `process` |
| `--policy FILE` | What this host accepts (`docs/features/auth.md`); an operator node with `--runtime process` refuses to start without one | none |
| `--check` | List this machine's missing system dependencies (a C compiler, the Python headers of `FG_PYTHON`, an open-file limit of 65536, nvrtc when it has GPUs), one `missing:` line each, and exit 1 when one is missing; nothing joins | off |
| `--memory SIZE\|PERCENT` | Memory for everything on the node, its workers included: `64GB`, `512MB`, `80%` | the node's cgroup `memory.max`, else `MemTotal` |


| Variable | Read by | Meaning | Default |
| --- | --- | --- | --- |
| `FG_LISTEN` | `fg server` | Bind address for clients and nodes | `0.0.0.0:7333` |
| `FG_CATALOG` | `fg server`, `fg gc`, `fg sql` | Postgres URL of the catalog | SQLite in each project's store |
| `FG_STATE_DIR` | `fg server` | Directory of the cluster CA (`tls/ca.pem`), and the SQLite catalog and disk cache of each project whose store is not a local directory (`projects/<org>.<project>/`) | `~/.fieldgraph/server` |
| `FG_CA` | client, `fg node` | The cluster CA (PEM file) | `~/.fieldgraph/ca.pem` |
| `FG_TOKEN` | client, `fg node`, `fg worker` | Credentials (`fg worker start --connect fg://`: a node token) | `~/.fieldgraph/credentials` (client and `fg worker`; `fg node` reads `FG_TOKEN` only) |
| `FG_HOST_ID` | `fg node` | Host id; equal ids share memory | the host name |
| `FG_HOST_LABELS` | `fg node` | Comma-separated labels `hosts=` matches | none |
| `FG_NODE_LISTEN` | `fg node` | Data port for peer nodes; peers dial its IP, or the machine's host name when it binds `0.0.0.0` | `0.0.0.0:0` |
| `FG_NODE_DIR` | `fg node` | Socket, unpacked bundles, disk cache | `~/.cache/fieldgraph/node-<host>` |
| `FG_PYTHON` | `fg node`, `fg worker start` | The Python with `fieldgraph` installed | `python3` |
| `FG_CACHE_ROOT` | `fg node` | Machine cache: `<root>/uv`, `<root>/envs` | `/var/cache/fg` |
| `FG_DISK_CACHE` | `fg node`, test mode | Bytes each project's disk cache keeps (blobs, and blocks of Lance files of `disk_cache=True` tables; design §7); past it the least recently read go (fetched again from the store when read); a soft bound (design §7). On a node also the budget of its data caches together (disk caches, bundles); envs and images go only when the disk has less than 10% free (design §7, "One node budget") | `64GB` |
| `FG_COMMIT_INTERVAL_MS` | `fg node`, test mode | Commit interval (design §7) | `10000` (test mode: `200`) |
| `FG_WORKER_IDLE_MS` | `fg node` | A project's released worker processes stop after it has had no job on the node this long | `300000` |
| `FG_TRANSPORTS` | any process | Allowed transports (`shm,unix,tcp`); tests use it to force one | all |
| `FG_SHM_DIR` | any process | Where shared-memory segments live | `/dev/shm` |
| `FG_NO_CGROUP` | `fg node` | Run process workers without cgroups, so without memory or CPU limits | unset |
| `FG_DOCKER_SOCKET` | `fg node --runtime docker` | Docker Engine API socket | `/var/run/docker.sock` |
| `FG_KUBE_API` | `fg node --runtime k3s` | Kubernetes API server | the in-cluster service |
| `FG_NODE_NAME` | `fg node --runtime k3s` | Kubernetes node its worker pods are pinned to | the host id |
| `FG_PROJECT` | `fg worker`, `fg sql` | Project of the command (`org.project` for an owner token or an operator node) | none |
| `FG_CLUSTER` | `fg worker start --connect fg://`, `fg worker stop`, `fg sql`, `fg diagram` | The coordinator | none |

`deploy/systemd/` holds user units for `fg server` and `fg node` (`Restart=always`,
`LimitNOFILE=65536`, settings in `~/.config/fieldgraph/*.env`). The node unit runs
`fg node --check` first, so a machine that lacks a dependency logs it and does not join.

## Placement

At `p.run` the coordinator places every worker definition before it records the job:
- The implicit `default` worker serves the ops no `p.worker` names. It runs one process
  on the home node.
- A defined worker goes to the nodes whose labels match `hosts=` (`"*"` matches any), that
  have at least `gpu` GPUs and a memory limit of at least `memory`. Workers are placed in
  graph order, so a step's producers are placed before it. Its `count` processes are dealt
  one by one (`deal` in `crates/coordinator/src/server.rs`), each to:
  1. a node that runs a worker of one of its producers (graph edges), if it has room;
  2. else the node with the most free GPUs (free memory for a CPU worker), counting the
     processes this job placed already;
  3. the home node first on ties.
- A GPU worker whose processes do not all fit the free GPUs cannot be held: three
  nodes with 1, 2 and 3 GPUs take `count=6, gpu=1` as 1/2/3, and `count=7` gets "needs 7
  GPUs; the hosts it may run on have … free".
- A worker whose steps touch a table in another store root (design §8, "Other store
  roots") goes only to nodes that see that root: the same `store_id` and a probe write,
  reported at registration and every `FG_STORE_PROBE_MS` (2000). Partition leases, `by=`
  buckets, DDP ranks, the home node and the node serving `p.sql`, uploads and downloads
  follow the same rule. When none fits, the planning error names the table, the root, the
  nodes that see it and each other node's reason.
- A worker no node can hold ("no host labelled …", "no host with gpu …", the GPU count
  above, "memory=… is more than the memory limit of every node it may run on (…)") is left
  unplaced: the job fails with that error, naming the worker, once one of its ops has a
  row to compute. A rerun whose cells are all cached needs no such host. A host policy that
  rejects the worker, and a store root no fitting node sees, are planning errors.
- The home node is the connected node with the fewest jobs, preferring one that holds a
  process of every worker serving a generator op.
- With `FG_LOG=fg_coordinator=info` the coordinator logs the decision before any worker starts:
  `planned job=… home=<host> ops=<name>=<op key>,… placement=<worker>@<host>x<count>,…`.
  A node's deployment mode is not an input, so the line is the same for `process`,
  `docker` and `k3s` nodes (`test_the_plan_is_the_same_whatever_mode_the_node_runs_in`).
  A job split into partition leases over several nodes logs `leased by partition` instead.

## Starting and restarting workers

- A node runtime starts the processes placed on it when it gets the job's `Lease`. A
  process outlives jobs: the next job of the project sends it `Assign` and reuses it, a
  loaded model included. A process is released once no job on the node lists its worker
  and it runs no call; released processes stop once the project has had no job on the node
  for `FG_WORKER_IDLE_MS`, or sooner when admission needs their memory (below). After an
  actor's job every process of the project stops at once. A stopping process calls each
  instance's `close()`, if it has one, and exits; one still running after 30 s is killed.
  A process is not released inside a running job when its ops are done: it holds its
  memory and GPU until the job ends.
- `fg worker stop NAME` (with `FG_CLUSTER`, `FG_PROJECT`) stops the processes of worker
  `NAME` on every node now, those started by hand too: the node kills those it started and
  closes the connection of the others, which then exit. While a job holds one of them it
  stops nothing and fails, naming the jobs to cancel first. A later job starts them again.
- A process that exits while still wanted is started again, after 0.1 s doubling to 5 s.
- A batch that waits for a process of its op to start (a process that never connects, or
  admission while no process on the node runs a call) fails its rows after 10 minutes,
  naming why (`no worker process started in 600 s: memory: needs …`). A batch waiting
  behind busy processes, or for memory or GPUs that running calls hold, has no deadline;
  one waiting for a process on another node leaves the deadline to that node.
- `fg worker start --connect fg://host:port NAME` starts one more process of `NAME` by hand.
  It adds to the `count` processes the node runtime starts; it is not restarted.
  - `fg://host:port` is a node's data port (the `peers to` address `fg node` prints), on
    this machine or another. The process gets a certificate from the coordinator
    `FG_CLUSTER` for its node token `FG_TOKEN`, once at start, as `fg node` does when it
    joins. Then it dials the data port with mutual TLS (cluster CA `FG_CA`); the node
    takes it if the token serves the organization of `FG_PROJECT`. A bare `FG_PROJECT=speech`
    is a project of the node's organization; a node serving every organization (an operator
    node) needs `FG_PROJECT=<org>.speech`.
  - Over TCP the node sends blobs and `Value`s as bytes, which the process keeps in
    `~/.cache/fieldgraph/worker-blobs`, and it sends the files it returns as bytes.
  - `unix://<node dir>/node.sock` connects to the node's socket on its own machine,
    without credentials.
- In `process` mode each worker runs in its own cgroup (`systemd-run --user --scope` with
  `CPUQuota` and `MemoryMax` from `cpu=` and `memory=`), inside the node's slice
  `fg-node-<pid>.slice`, whose `MemoryMax` is the node limit. A machine that gives the user
  no cgroups makes `fg node` fail at start, unless `FG_NO_CGROUP` is set. A node started
  outside a login session (cron, ssh without PAM), where `XDG_RUNTIME_DIR` is unset, reaches
  the user's systemd manager through `/run/user/<uid>/bus` when it exists.
- A `process` worker runs as the node's user. Without a policy it gets the node's
  environment minus its `FG_*` settings and cloud credentials; with one, only the
  variables the policy names ([secrets.md](secrets.md)).

## Memory

The node limit (`--memory`) covers the node's buffers and every worker process it runs:
- **The kernel enforces both limits:** each worker's cgroup at its `memory=`, the node's
  slice at the node limit.
- **Admission.** A worker process starts only when its `memory=` fits next to the running
  workers, min(10%, 4 GB) of headroom and 256 MB for buffers. Until then it waits, and
  `fg.workers` shows `status` `waiting` with a `reason` like "memory: needs 24.0 GB,
  10.0 GB free on gpu-1". Released processes (kept for `FG_WORKER_IDLE_MS`), of any
  project, are stopped first to make room.
- **GPUs.** A node reports each GPU with its memory (`nvidia-smi`; without it, one GPU of
  unknown memory per `/dev/nvidia<N>`). In `process` mode admission also takes GPUs, over
  every job on the node: `gpu=1` or more takes that many whole GPUs no process holds, a
  fraction packs onto the fullest GPU it fits next to (`gpu=0.5` is half a GPU's memory),
  and the process gets them in `CUDA_VISIBLE_DEVICES`. Until they are free it waits, with
  `reason` "gpu: needs 1, every GPU of gpu-1 is held". The GPUs are free again when the
  process exits; a restart picks again. `docker` and `k3s` request whole devices from the
  container runtime (`ceil(gpu)`). Placement still counts a node's GPUs as one sum: three
  `gpu=0.6` processes fit a 2-GPU node at planning, and the third waits on the node.
- **Planning.** A worker whose `memory=` is more than every node's limit, and a job whose
  workers placed on one node need more than its limit leaves for workers, are planning
  errors naming the workers and the node.
- **Buffers.** The edges, live logs and reorder buffers of the node's jobs share what is
  left: the node limit less the running workers' `memory=` and the headroom, set again
  whenever a worker starts or stops (`docs/features/execution.md`).
- **Shared memory.** A worker writes its batches into its connection's arena, and the
  node reads them there until it is done with them; those pages count against the
  worker's `memory=`. The arena is half its `memory=` (512 MB without one). A batch that
  finds it full goes in a one-off segment, which the node copies into its own memory.


## Environments

Workers run the client's Python version (`3.12`; the job's code carries it), so functions
pickled by value run as the client compiled them. A node whose `FG_PYTHON` is another
version builds every env below on a uv-managed Python of the client's version, and a job
without a lockfile gets `<root>/envs/python-<version>`: that Python with `pyarrow`,
`pandas` and `cloudpickle`, shared by every job on the machine. A `docker://` env keeps
the image's Python; a worker refuses code pickled by value by another version.

- `env=None`: the uv env of the client project's `uv.lock` when the bundle has one, else
  the node's own `FG_PYTHON`.
- `env="<dir>"`: the uv env of `<dir>/pyproject.toml` and `<dir>/uv.lock`, relative to the
  client project. It holds third-party packages only (`uv sync --frozen
  --no-install-project --no-dev`).
- An env builds once per machine into `<root>/envs/<hash of uv.lock and Python version>`,
  from the machine's uv cache `<root>/uv`, with hard links. A file lock makes concurrent
  builds wait for the first.
- Lockfiles with path, directory, editable or git sources build under
  `<root>/projects/<org>.<project>/`, so other projects never see those packages.
- Workers in a uv env append the node's `fieldgraph` and its runtime dependencies to
  `sys.path`, after the env's own packages.
- `env="docker://<image>@sha256:<digest>"` runs that image in `docker` and `k3s` mode. In
  `process` mode (`crates/node/src/image.rs`):
  - The node pulls the image from its registry by digest, without a Docker daemon (an
    anonymous token from the registry's `WWW-Authenticate` service), checks every blob
    against its digest, and unpacks the layers with their whiteouts into
    `<root>/images/<digest>/rootfs`, once per machine.
  - It installs the worker's packages (pyarrow, pandas, cloudpickle) for the image's
    `python3` into `/opt/fieldgraph/env` inside it, with uv and the machine's uv cache.
  - The worker runs inside the image as a process: a user and mount namespace
    (`unshare -r`, no root), the host's `/home`, `/tmp`, `/nix`, the node's sockets and
    caches bind-mounted, then `chroot`. The image's glibc must be at least the one the
    `fieldgraph` extension was built against (2.39 here, so Debian trixie, not bookworm).
- A `docker://` env without `@sha256:` is rejected by `p.worker`.

## Code bundles

- The client project is the nearest directory with a `pyproject.toml` above the running
  script, or above the working directory when there is no script or the script is inside
  the Python installation (`python -m pytest`, a REPL).
- At `p.run` the client packs its project's Python source, `pyproject.toml` and `uv.lock`
  files into a tar archive with fixed metadata, so the same source gives the same hash
  (design §6; `fg.jobs.bundle`). A `Project` packs and uploads it again only when a
  file's path, size or mtime changes, or when no job names its last upload (a refused
  `p.run`, an actor; `fg gc` may have erased it). The client also pickles the job's call
  sites (ops and constant arguments). Both are blobs, and the catalog keeps the call
  sites' hash with the job (`job_code`). Test mode's in-process worker loads its call
  sites from that blob as a worker process does.
- `Assign` names both hashes. A worker on the client's host imports from the client's
  directories; elsewhere it unpacks the bundle and imports from it.

## Transports

| Peers | Transport | How |
| --- | --- | --- |
| Same process | `direct` | Frames passed as values (test mode) |
| Same host id | `shm` | Bodies of 64 KiB and more as buffers in the connection's `/dev/shm` arena, each copied once (`crates/protocol/src/transport/buffers.rs`); the Unix socket carries the region's name |
| Same host id, no shared memory | `unix` | Arrow IPC inline on the Unix socket |
| Different host ids | `tcp` | TLS with the cluster CA; node data ports require client certificates |

- The dialing side lists what it supports in `Hello`; the accepting side checks the peer
  ([auth.md](auth.md#tls)), then answers with the one it chose. `fg.workers.transport` records it per worker process: the link between
  the worker and its node runtime. Links between node runtimes (`tcp` across host ids)
  carry no worker, so they are not rows of `fg.workers`.
- A receiver maps the sender's arena once; its Arrow arrays point into the region, and
  dropping the last of them sends `Release` so the sender reuses it. The arena file stays
  until the connection closes, so a third process can map a region passed on to it
  (below); a node removes the arenas of processes that died without removing their own.
- A per-row `Batch` carries the op's input columns only, plus `__fg_seed`, each row's RNG
  seed from its cell key; rows' `_id`s stay with the node, which matches results by
  position (a fused graph's router still gets them). A `Stream` or `Source` batch carries
  the call's seed in `stream.seed`.
- `FG_LOG=fgp=trace` logs every message a process sends and receives
  ([transport.md](transport.md)).
- QUIC is not implemented.

**Hand-off by reference** (same host id only; across machines bytes are always copied):
- A body buffer that already lives in memory another process on the machine can map is
  sent as a `Ref` (file, offset, length) instead of being copied: a region of a peer's
  arena this process mapped (an input a worker passes on, or a worker's Result the node
  forwards to the next worker), a NumPy `memmap` of a `/dev/shm` file, or a torch tensor
  in shared memory under the `file_system` strategy. The rest, and buffers under 64 KiB,
  are copied once into the sender's arena.
- The sender holds a lent buffer until the receiver's `Unref`; a forwarding node lends on
  what it was lent, so memory stays mapped until its last reader is done.
- Only an array whose rows lie back to back in one buffer can be named in place; a batch
  of separately allocated tensors is copied like private memory.
- A tensor on a GPU is copied to the host through a pinned staging buffer (cell keys and
  commits need its bytes) and exported as a CUDA IPC handle in an internal column
  `__fg_cuda_<column>`. The node hands the handles to the first per-row op that reads the
  column, only for the rows it computes; that worker opens each handle in place (no copy
  back to the GPU) or, without that GPU, releases it. Every other handle (rows that hit,
  other readers, resends, readers on another machine) goes back to the producing process
  in a `Discard` message, so each export is released exactly once. The GPU path is tested
  against a stand-in device layer; it has not run on a GPU.

## Generator calls and stream parameters

- A generator call (a source, an N→M or N→1 call, a value call) runs in one worker process
  until it ends. The process runs each such call in a thread of its own, so a call blocked
  reading a stream that another call of the same process yields never stops that call.
  Per-row batches run one at a time in their own thread.
- The node runtime pulls yields with `Read`; each `Yield` carries the read positions when
  it was yielded. The worker asks for rows of stream parameters with `Read` (a parameter, a
  pass and an offset); the node answers `Rows` from the job's stream feed.
- The home node runs the stage of every call that reads streams (and of sources, value
  calls and per-row calls with a stream parameter): it feeds the stream parameters and
  commits the yields through its own commit log.
- DDP rank `r` of a call runs on process `r` of the op's worker, and `by=` bucket `b` on
  process `b mod count`, counted over the worker's placements on every node. Other
  generator calls run on a process of the home node, or, when the op's worker has none
  there, on a process of another node it is placed on (the placement running the fewest
  of the job's calls, its processes in turn). Per-row calls with a stream parameter run on
  the home node only. A worker with fewer processes than ranks or partitions is a
  planning error.
- A call on a process of another node goes to that node as a `Batch`, which it relays to
  its worker. The worker's `Read`s of stream parameters go back to the home node over
  the same connection, and its `Yield`s come back as replies. Stream rows and yields
  cross the network once each; the inputs are not read from the store on the other node.
- A DDP rank gets `RANK`, `WORLD_SIZE`, `LOCAL_RANK` (its index among the group's
  processes on its machine), `LOCAL_WORLD_SIZE`, `MASTER_ADDR` (the host in the announced
  address of rank 0's node) and `MASTER_PORT` (from the call id, 20000–39999; not
  reserved, so another process may hold it).
- `Value` arguments (also inside `init`) travel as the key of the call that produced them;
  the worker reads the committed value through the node runtime.
- Edits of editable tables go from the coordinator to every node runtime, so a job that
  lists the table reads them live.

## Workers in other languages

A worker is any process speaking FGP; `crates/node/examples/rust_worker.rs` is one in
Rust serving the per-row op `double`.
- The client defines the op by its signature: a Python function of the same name (its
  body runs only as described below), in a `p.worker(...)` the process joins.
- The process is started by hand on the node's machine with `FG_NODE_SOCKET`,
  `FG_PROJECT` and `FG_WORKER_NAME`. Its `Hello` names the ops it serves (`ops`) and, for
  each, the version of the code serving it (`code`: here a hash of its source file and the
  workspace `Cargo.lock`, its reached code and dependency versions).
- The declared version joins the op key of every cell (`fg.calls.op_key`), so a change of
  the source or of a dependency recomputes the op's cells.
- The node runtime records each declaration with the coordinator when the process
  connects; a later declaration of the same op by a process of the same worker replaces
  it. Planning keys the op by the recorded version, so the key never depends on which
  processes are connected when the job starts. Workers of one job recording different
  versions of one op are a planning error.
- Only processes declaring that version run the op's batches, all on the home node. When
  none of them is connected there, the op's rows fail with a `WorkerError` naming the op
  and the version (`fg.errors`), rather than wait or run the Python stub.
- Until a process of the worker declares a version, jobs key the op by the stub, and the
  worker's Python processes run it, on any node. A process declaring a version serves the
  op from the next job planned after it connects, never a job planned before.
- Only per-row (1→1) ops are served this way.

## Failures

- A dropped connection fails every request waiting on it.
- A TCP peer that stops answering (a power cut, a network partition) counts as dropped
  after 10 s: keepalive probes on idle connections, `TCP_USER_TIMEOUT` with data in
  flight, and a 10 s limit on dials (`crates/protocol/src/transport/liveness.rs`). A stopped
  process (SIGSTOP) is not detected this way: its kernel still answers for it.
- When a process the node started exits, the node kills what is left in its scope
  (children it forked) and fails its connection, even while a child still holds the
  socket open. Every request waiting on it fails at once.
- A batch whose worker dies is sent again to another process, or to the same slot once
  restarted, up to `retries` times (at least twice). The batch in flight counts one
  attempt; batches still waiting for a process count none. After that its rows are recorded
  in `fg.errors` as `WorkerDied`, or `OutOfMemory` when the worker's cgroup recorded an
  OOM kill.
- A batch of a `batch=` op whose worker is OOM-killed is split by the op's queue instead
  (`docs/features/batching.md`). Each kill writes an `fg.logs` line naming the worker, its
  `memory=` and the cgroup's peak usage, with the hint to raise `memory=` in `p.worker`.
- Process workers start with `oom_score_adj` 800 (`choom`, when the machine has it), and
  `fg node` lowers its own as far as it may (-800 with `CAP_SYS_RESOURCE`, else it keeps
  its value), so under memory pressure the kernel kills a worker, not the node runtime.
- A worker's scope has `MemoryMax` and no swap, and no `MemoryHigh`. Without swap,
  `MemoryHigh` only throttles: a process allocating 640 MiB under `MemoryMax=512M` and
  `MemoryHigh` at 90% is killed after 107 s instead of 0.3 s, which delays every split.
- When a node runtime disconnects, its jobs go back to the queue. The next node to
  connect takes them under a new lease generation. Commits carrying an older generation
  are refused. The rerun skips cells already committed, and commits are idempotent by
  row key. A streaming call the lost node was running resumes from its last committed
  yield of the `resume=` type.
- A node runtime keeps its id across restarts: it saves the id in `identity.json` of its
  node directory (`FG_NODE_DIR`) and joins under it again. The coordinator gives it that id
  when the id names the node's host and no connected node holds it, else a fresh one. A
  restarted node holds no jobs: the leases it held went back to the queue when it left,
  and a log it wrote but never reported stays unbuilt until the project next opens. The
  open builds it: entries under a lease generation that went back to the queue are
  refused, and the others are built ("Rebuilding the catalog" in
  `docs/features/partitions.md`).
- When the coordinator goes away, node runtimes keep running their jobs (calls to it wait)
  and dial it again. `fg server` keeps unfinished jobs and the lease generation in
  `<FG_STATE_DIR>/jobs.json`; a node that rejoins under its id keeps the jobs it reports,
  under their generation, and catches up edits of live tables from the store. A node
  reports only the jobs it runs whole as their home node: the restarted coordinator does
  not know the partition leases of a split or partitioned job, so it leases such a job
  again (a split job then runs whole on one node, `docs/features/partitions.md`). Jobs no
  node claims within `FG_REJOIN_GRACE_MS` (10 s) are leased again. A job a node reports
  that ended meanwhile (cancelled while no node ran it) or was leased again elsewhere gets
  a cancel: the node stops it at once, and its report of the end changes nothing.
- A client whose coordinator connection drops dials it again at its next call, for up to
  60 s (`apps/py/src/client.rs`). A `wait`, `progress`, `cancel` or `pin` that was in
  flight is sent again; any other call fails with the dropped connection.
- A DDP rank that dies or fails ends the group's attempt: every rank's process is killed
  and the group starts again, rank 0 from its last yield (`resume=`). A group that stops
  yielding is detected only with the op's `timeout=`.
- `job.cancel()` reaches every node runtime. Each one:
  - kills every process running only calls of that job: a batch, or a generator call
    (streaming calls, sources, DDP ranks, `by=` buckets). In `docker` mode it kills the
    process's container (`POST /containers/<name>/kill`), in `k3s` mode it deletes its pod.
    A process also running a call of another job, and one started by hand, gets `Cancel`
    and exits if it is running a batch of the job;
  - stops for good the processes of the job's workers that no other running job there
    uses, so none restarts for the cancelled job. A process another job uses starts again;
  - sends no `Assign` of the cancelled job to a process that connects;
  - retries nothing. Its stages end, and it reports the job `cancelled`, also when a stage
    failed because its process was killed.

  `jobs.json` keeps the cancel: a job whose node is gone ends `cancelled` at once, and a
  job leased again after a node or coordinator restart ends `cancelled` instead of running.
- A job's status counts its failed rows from its `fg.errors` rows, and a job leased again
  goes on from the counters its last commit saved: rows that failed before a coordinator
  restart still make it `partial`.
- A streaming call whose worker process dies fails that attempt, also when the slot has
  restarted since (reads go only to the process the call started on); it resumes like any failed
  attempt (`resume=`). A `by=` bucket's next attempt runs on the next process. A call
  OOM-killed twice at the same read positions fails with `OutOfMemory`, naming the call.

## Updates

`fg update VERSION|latest` sets the fieldgraph version the cluster runs
(`crates/core/src/update.rs`, `crates/coordinator/src/server/version.rs`).

```
  fg update 0.2.0 ──> coordinator: uv pip install fieldgraph==0.2.0 into its Python,
                      writes <FG_STATE_DIR>/version, replies, restarts on 0.2.0
                                    │
            node runtime ──"update" every 5 s──> {version, now: holds no work}
                                    │
     version differs and now: stop its workers, install it, restart on it, join again
```

- Only the owner's token (or a cluster without tokens) may run it. `latest` is the
  newest version uv resolves when the command runs; nothing checks for versions on its
  own.
- A process updates itself only when it is the `fg` script of an installed fieldgraph
  package: `FG_PYTHON` is the interpreter running it. uv installs into that Python
  (`pip` without uv), and the process runs its command line again (`exec`). A `fg`
  binary built by Cargo, or an install that leaves another version, fails with the
  reason in the log; the process keeps running its version, and a node tries again
  after 10 minutes.
- A node runtime on another version gets no new job or partition lease: jobs wait for a
  node on the cluster's version. It finishes what it runs, and still serves queries,
  uploads and blobs. A node holding a `follow=True` job or an actor holds work until
  that job ends, so it updates only then.
- A coordinator that starts on another version than `<FG_STATE_DIR>/version` updates
  before it serves; so does a node runtime on another version when it joins. A recreated
  container starts on its image's version and updates again.
- `fg.nodes.version` is the version each node runtime runs.
- A job that finds only nodes on other versions waits, and the coordinator logs a warning
  naming them and their versions.
- Processes on two versions talk to each other during an update. Nothing checks that
  the two speak the same protocol.
- A coordinator and a node run from one environment share its package: the coordinator's
  install changes it under the node, whose workers started before the node updates load
  the new version.
- Only process workers are stopped before a node restarts; `--runtime docker` and `k3s`
  updates are not tested.

## Blobs

- A worker's file goes into its node's disk cache and waits for the node's next commit.
  It stays there only when a `disk_cache=True` table or a call value names it; otherwise it goes
  once no job of the project runs on the node (`Store::release_disk_cache`). A client's
  upload (`put_blob` on its data connection) stays too, until evicted.
  At most `UPLOAD_BYTES` (256 MB) wait; past it, a put writes them out first, so a slow
  store blocks the producer. Waiting blobs are pinned: eviction skips them, so they can
  take the disk cache past `FG_DISK_CACHE`; the node logs the excess (`DiskCache::report`).
- A blob moves in pieces of `BLOB_CHUNK` (8 MB): uploads (`put_blob` parts the node appends
  to one file), `Fetch` replies (one piece each; a shorter reply is the last), reads from
  the store into the disk cache, and writes into `blobs.lance` (a larger blob goes in as its
  cache file's URI, which Lance copies). No process holds a large blob whole, except where a
  caller asks for its bytes in memory (call values, `fg ui` reading a code bundle).
- A node writes a commit log, or replies to a peer's batch, only after it has written the
  waiting blobs as one fragment of `store/blobs.lance` (`BlobStore::settle`): a commit is
  never durable before the blobs it names (design §7). The coordinator settles before a
  literal table write, and while it plans a job (its code bundle), before the job's plan
  goes to any node; a job whose bundle fails to settle ends failed. Test mode settles
  before each commit.
- A blob whose hash `blobs.lance` already holds is not written again. Two nodes settling
  the same new hash at the same moment can each write it: the lookup and the append are
  not one transaction. Reads take either row; GC removes both.
- Retention (hourly, or `fg gc`) deletes unreferenced hashes and merges runs of adjacent packs under 32 MB of
  blob bytes (read from the blob descriptors) into packs of about 32 MB. Larger packs are
  never rewritten: a pack whose blobs are all deleted goes away, a partly deleted one keeps
  its deleted bytes. Pack count stays near bytes stored / 32 MB plus the large packs.
  Versions of `blobs.lance` older than the retention cutoff are removed, which frees the
  deleted bytes.
- Every node commits its packs to `blobs.lance` directly. Lance commits a version with a
  conditional put on `s3://`, `gs://` and local stores, and appends never conflict; a
  store without conditional puts cannot hold `blobs.lance` safely.
- A node resolves a hash for its worker from its disk cache, then from the peers that sent
  it batches of that project or answered its batches, then from the object store. A peer
  serves only its disk cache, and only blobs of the projects the asking node serves.
- A worker on the same machine gets the path of the blob's file in its node's disk cache.
- `fg server --store s3://…` and `gs://…` take credentials and endpoint from the
  environment (`AWS_*`, `GOOGLE_*`).

## Tests

`tests/` runs every test that takes the `p` fixture twice: in test mode and on a local
cluster (one `fg server` and one `fg node` for the session; `FG_TEST_MODES=tm` or `lc`
picks one). Tests marked `in_process` observe the client process itself (counters in its
memory, its environment, its store's files); they run in test mode only,
and `tests/test_workers.py` checks the same behaviors on a cluster through files the
workers write.

## Not implemented

- Workers in other languages for shapes other than 1→1.
