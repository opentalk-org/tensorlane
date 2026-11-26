# Redesign step 3: resources, waits, disk, operations (plan)

Rules 7 and 12 and §5 rows E–H of `redesign.md`, simplest version of each. No commit path,
lease, commit-log or partition change (step 4 owns those). One commit per item on `main`.

## 1. Warm workers (rule 7)

Status: built (ec9fd4ef). Release inside a running job not built.


- Delete `Reap::Plain` (`node.rs`, `node/leases.rs`) and `Proc::holds_instance`: every
  process of a project stays `FG_WORKER_IDLE_MS` (5 min) after the project's last job on the
  node; after an actor's job, none.
- Admission (`processes.rs` `stop_idle_processes`): an idle process (no open call) whose
  worker no running job on the node lists is released: admission stops it when a new
  process needs the room, of the same project too. Running jobs (follow jobs, loops, actors)
  and hand-started workers keep theirs.
- Not done: release inside a running job when one op reaches the end of its input (row ops
  have no stage of their own to report it); a process is released when its jobs end.
- Docs: `docs/features/workers.md` (starting and restarting, memory, `FG_WORKER_IDLE_MS`).
- Use case (lc, `tests/test_workers.py`): two jobs of plain ops in a row; the second runs on
  the first job's pid and starts no process. The old "plain workers stop with their job"
  tests are rewritten to it.

## 2. GPU (rule 7)

Status: built (dcf6be2f, 79965e1c). Placement still sums GPU fractions per node, not per device.


- `fg_core::machine_gpus()` returns the device list: index and memory, from `nvidia-smi
  --query-gpu=index,memory.total`, else `/dev/nvidia<N>` with unknown memory.
  `Resources` gains `gpu_memory` (bytes per device; protocol only, no system column).
- Node admission (`admit`) also takes devices: `gpu >= 1` takes `ceil(gpu)` devices no
  process holds; a fraction packs onto the device whose held fractions leave room
  (fraction of that device's memory). The process gets `CUDA_VISIBLE_DEVICES` (process
  mode; docker/k3s keep their whole-device requests). Without `nvidia-smi` fractions pack
  by count. Devices are freed and picked again wherever `admitted` is. It waits with a reason in
  `fg.workers.reason` until devices are free; held devices count every job on the node.
- Use case: unit test of the device picker over a fake device list (2 devices, `gpu=1`,
  `gpu=0.5` x 3, `gpu=2`).

## 3. A fully cached run needs no GPU host

Status: built (ce348819). Envs are still built and workers started at lease for cached ops that can be placed.


- Coordinator placement (`placement.rs`): a worker no host can hold (labels, gpu, memory)
  is left unplaced, its error kept in the plan, instead of failing planning. Host policy
  errors stay planning errors. Workers still start at lease, as today.
- Node (`pool.rs`): the first batch or call that needs an unplaced worker fails the job
  with that planning error. A fully cached op never asks for a worker.
- Use case (lc): run with a plain worker, redefine it `gpu=1` (placement is not in the
  key), rerun: all cached, no GPU on the box. Append a row: the run fails naming the worker.

## 4. Waits (rule 12)

Status: partly built. `GLIBC_TUNABLES` exit reproduced (stack overflow, exit 134) and fixed (c1376439); start deadline (65332b2c, 79965e1c). Not built: poisoned-lock recovery (cause not found), ENOSPC text in the batching queue (full disk tried three ways: visible ENOSPC row failures or success, no hang), link-drop recovery; lease and commit waits are step 4's.


- Poisoned lock after a full disk: coordinator `fleet.rs` and node locks taken across a
  panic recover the guard instead of panicking every later caller.
- Full node disk: a write error (`ENOSPC`) in the batching queue or a commit fails the job
  with the error's text, not "batching queue stopped" (`batching.rs:97`).
- Waits on a worker start get a deadline: admission waiting for memory or devices, and a
  placed process that never connects, fail the job after 10 minutes with the reason in
  `fg.workers.reason`. A batch waiting behind busy processes has none (long batches). Outside-input waits (follow jobs, loops, actors) have none.
- Node link drop recovery and the `GLIBC_TUNABLES` exit: try to reproduce on a local
  cluster; fix if reproduced, else report.

## 5. Disk budget (G)

Status: built (41dfc626).


- Left out: the uv cache (env files are hard links into it; `uv sync` reads it) and
  `worker-blobs` (a hand-started worker's, on its own machine; the node cannot see its use).
- One node budget (`FG_DISK_CACHE`, default 64 GB) swept LRU over the node's caches: each
  project's blob and block cache, `<cache_root>/envs/*`, `images/*`, bundles,
  `<cache_root>/hf` and `torch` (`HF_HOME`, `TORCH_HOME` for workers unless set on the node). Sizes count a
  hard-linked inode once. Pinned: blobs waiting for commit, a file being handed to a reader,
  envs and images of running processes or being built, bundles of running jobs; kept
  `disk_cache=` files go last.
- Use case: unit test over a temp tree (hard-linked env, pinned blob, kept block, budget
  below the total).

## 6. Operations (H)

Status: built (154250f3). Container stop tested against the mock Engine API only.


- `deploy/systemd/fg-server.service`, `fg-node.service` (`Restart=always`, env file).
- `fg node --check` (in `fieldgraph.pyi`, its copy and `design.md`): lists missing system deps (C compiler, Python headers of `FG_PYTHON`,
  open-file limit below 65536, nvrtc when GPUs exist) and exits non-zero when any is missing.
- Cancel in docker/k3s: stop the container (`docker kill`, pod delete) of a process running
  only calls of the cancelled job; never one serving another job, never a hand-started one.
- Use cases: `fg node --check` in a test (lc fixture's env); docker stop through the mock
  Engine API.
