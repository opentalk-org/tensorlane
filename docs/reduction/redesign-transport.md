# Redesign: transport + node host + worker (proposal, read-only survey 2026-11-30)

Scope: `next/crates/protocol/src` (8,425), `next/crates/node/src` without `execution/` (14,083), `next/python/fieldgraph/workers/worker.py` (2,142). **Today 24,650 lines → proposed ~9,230** (including the unbuilt U1–U5 features and optional FUSE). Line counts are `wc -l` with tests; estimates are code + a thin test module, every file ≤ 400. Source inventory: `next/reduction/node-protocol-python.md` (its estimate was ~12.3k for this scope by deduplication).

The core move: today there are **three stacked multiplexers** (Pipe: window/retry/dedupe/order; Peer: seq routing + path/bulk chunk striping + Ack; Conn: frame + shm body) and **four call paths per worker operation** (local, remote, in-process, proxy-feed). Replace them with one primitive, the **Link of bidirectional streams**, and express every interaction (control RPC, edge push, publish, upload, blob range, SQL rows, worker call, stream feed, actor call) as one stream on it.

## R1. One frame, no message enum

Replaces: `message.rs` (484, 32 variants), `frame.rs` (519, 4 body kinds, `FrameSplitter`, `split_handles`), the `Chunk`/`Ack`/`Env`/`Request`/`Reply`/`Release`/`Unref` plumbing in `pipe.rs` and `peer.rs`.

```text
┌──────────── fixed 24-byte header ─────────────┐┌─ meta ─┐┌──── body ────┐
│ stream u64 │ seq u32 │ flags u8 │ body u8 │    ││ JSON   ││ none | IPC   │
│ credit u32 │ meta_len u32 │ body_len u32      ││        ││ | shm handle │
└───────────────────────────────────────────────┘└────────┘└──────────────┘
flags: OPEN (meta = {method, ...args}) · FIN · ERR (meta = Error) · CANCEL · ACK (credit only)
```

- A request is `OPEN` on a fresh stream id; the reply is `FIN` on the same id; a streamed reply is frames then `FIN`. A push stream (edge rows, publish, progress, logs) is the same thing with many frames. There is no "message type": the method string in `OPEN` meta selects a handler, and the payload is a serde struct defined **next to its handler** (lease, publish, progress, hello…).
- Body kinds shrink from 4 to 3: none, Arrow IPC bytes (TCP/Unix), shm handle (R4). The one-off `/dev/shm` segment fallback (`BodyKind::Shm`, `shm.rs` 132) goes: arena full → wait for a `Release` with a deadline (bounded memory, rule 6), batch larger than the arena → IPC bytes.
- Header JSON stays so non-Python workers stay language-neutral; it is never on the hot path for bytes (bodies are Arrow, `Bytes` slices, vectored write as today).
- Typed errors replace string matching: `ERR` meta carries `fg_core::Error` kinds, so OOM is `Error::Oom` end to end (today `"OutOfMemory"` matched in pool.rs:2211 and worker.py:262).

New: `link/frame.rs` 220.

## R2. One Link: credit-flow-controlled streams over N sockets

Replaces: `pipe.rs` (1,490: `Window`, `PipeBudget` BW×RTT estimator, `last_limit`, overload halving, per-key retry + dedupe, `PipeRecv` reorder, `split_chunks`/`Reassembly`), `peer.rs` (923: `Router`, path/bulk lanes, `Replies`, ack table + TTL pruning, `socket_drops`, `Sessions`), `conn.rs` (813: `Tx`/`Rx`/`StreamWriter` poisoning/`Lending`/`TxCleanup`/trace), and the three `PipeSend` copies (host.rs:594 `Control`, :649 `Uplink`, plus `Upload` data.rs:247; the copies in apps/py client.rs:65 and coordinator server.rs:310 disappear too, outside this scope).

Design (HTTP/2/QUIC flow control, carried over striped TCP so SSH tunnels and the relay keep working):

1. **Receiver-granted credit instead of a BW×RTT estimate.** Each stream gets an initial byte credit (64 MiB data streams, 1 MiB control); the receiver returns credit (`ACK`) as its consumer takes frames; a link-wide receive budget (`fg_core::Budget`, e.g. 256 MiB) caps the sum. At 150 ms, 64 MiB/stream sustains 3.6 Gbit/s per stream and the 256 MiB link budget 14 Gbit/s, with no RTT sampling, no window growth phase, no 429/503 halving. Credit is also the backpressure that makes every queue bounded.
2. **The credit window is the retransmit buffer.** Senders keep unacked frames (`Bytes` refcounts, zero copy) until acked. When a socket drops, every unacked frame is resent on the remaining sockets; when the whole link drops, the dialer redials with the session id and the receiver's `Hello` lists `next_seq` per open stream, so the sender resends exactly the gap. Receivers deliver in seq order and drop `seq < next` — exactly-once in-order streams with one integer per stream, replacing `Env{pipe,key,from}`, the dedupe maps and `Retry::EDGE`'s resend. Application retries (store calls, rejoin) keep the 40-line `Retry::run` loop.
3. **One socket set, priority in user space.** All TCP sockets set `TCP_NOTSENT_LOWAT` (128 KiB), so the kernel holds little unsent data and control frames jump the bulk queue in the per-socket writer task (two queues: control, bulk). This removes the path/bulk lane split and its 14 KiB path chunking (19 path conns + BW-sized bulk conns today). Bodies are cut into ≤ 1 MiB frames (`Bytes::slice`, no copy) and each frame goes to the least-queued socket.
4. **Socket count from the credit counter.** Start 4 sockets on TCP; open another (session join, up to 64) whenever unacked bytes per socket exceed 3 MiB (today's `BULK_PER_CONN` rule, pipe.rs:161) — the same BDP sizing without measuring RTT or bandwidth. Unix and in-process links have exactly one carrier.
5. **Cancel-safety in one place.** Each socket has one writer task fed by a channel; callers never hold a socket write, so a cancelled `send` cannot leave a half frame (replaces `StreamWriter` poisoning + `PoisonOnDrop`).
6. Carriers: in-process (frames over a channel, test mode `[tm]`), Unix (+shm R4), TCP+TLS×N.

API (whole surface): `link.call(method, args, body) -> Reply`, `link.open(method, args) -> (Sender, Receiver)`, `Sender::send(meta, body)`, `Receiver::next()`, drop = CANCEL; server side `serve(link, &Router)` with `Router: method → async handler(Stream)`.

New: `link/streams.rs` 380 (stream table, credit, reorder, resend), `link/sockets.rs` 300 (writer/reader tasks, priority queues, add/drop socket, session join), `link/api.rs` 200. Risk: the 150 ms throughput claim must be measured before the old code is deleted (bench 64 MiB credit vs today at 150 ms / 1% loss, netem). Fallback if Cubic sockets need more in flight: raise the per-socket threshold or the socket cap — parameters, not code.

## R3. One handshake, one dial path

Replaces: `net.rs` (591), `tls.rs` (225), `liveness.rs` (83), `transport.rs` (30), `data.rs` (589: `node_peer` dial race, `Upload`, `DataConn`, `fetch_chunks`/`fetch_to`), host.rs `hello`/`join` (~150), net.rs `client_hello` (one `Hello` builder for node, client, worker, coordinator).

- `dial(addr, hello) -> Link`: Unix or TCP+TLS (rustls/rcgen kept), `Hello` both ways chooses the carrier (shm when same host id), session id bound to the client cert (kept, security), 256-handshake cap and 10 s/30 s handshake timeouts kept, keepalive + `TCP_USER_TIMEOUT` per the architecture §4 table via `setsockopt` (kept as is, 40 lines).
- Dial race: direct (3 s) vs coordinator relay after 1 s, kept; relay `pass_through` is a byte splice per socket, so striped sockets relay unchanged.
- Upload and blob fetch are no longer link types: they are streams (`blob.put`, `blob.read`, R6).

New: `link/net.rs` 380 (dial/listen/handshake/hello/liveness), `link/tls.rs` 150, `link/relay.rs` 100 (dial race + pass-through).

## R4. Shared memory: one arena, one layout, `Ref` kept

Replaces: `arena.rs` (419), `buffers.rs` (404), `shareable.rs` (70), `shm.rs` (132), conn.rs `Lending`/`TxCleanup` (~100).

Keep exactly the zero-copy properties: one copy into the per-connection memfd arena on send (none if the buffer is already in a known shm mapping → `Ref`), receiver maps read-only (zero copy), `Release` on drop. Simplify: the arena is a memfd passed once over the Unix socket (`SCM_RIGHTS`) instead of named files under `FG_SHM_DIR` (deletes `remove_dead_arenas` and name bookkeeping: the kernel frees it when both ends close); a region is a bump allocator with release by offset (the ring and `RegionState` machine collapse); the layout encoder stays custom because `Ref` needs per-buffer locations across mappings (standard IPC has one contiguous body). `Release` is an `ACK` flag on the body's stream, not a message.

New: `link/shm.rs` 380 (arena + layout + Ref registry). Risk: Python numpy/torch shm registration (tensors.py, out of scope) must register memfd mappings the same way it registers `/dev/shm` files today; keep `/dev/shm` files if that proves awkward (+60).

## R5. One worker protocol: every op shape is one call stream

Replaces: pool.rs (3,039) paths `batch`, `run_remote_batch`/`handle_remote_batch`, `GenCall`, `RemoteStreamCall`, `start_call`/`start_remote_stream`, `in_process_frame`/`in_process_request`; peers.rs `remote_batch_request`, `remote_stream_request`, `ProxyStreamFeed`, `spawn_peer_reader`; processes.rs `worker_request`/`remote_worker_request`/`local_worker_request`/`worker_frame` (four variants of one handler); worker.py `_Run`/`_SourceRun`/`_StreamRun`/`_ActorRun` dispatch.

```text
node                         worker (local, or behind a remote node that splices the stream)
OPEN worker.call {op, shape, job, seeds?} ──►  run(op)
input frames (rows | method calls)   ──────►    rows: per-row/batched  expand: generator
◄────── output frames (results | yields | log | progress)   source: no input  stream: iterator
◄────── FIN | ERR{Oom|Row|...}                 actor: input frames are method invocations
nested OPEN feed.read {pass, offset} ──► forwarded to whoever opened the parent call
```

- **Location transparency by splicing.** A call to a worker on another node is `worker.call` on the node↔node link; the remote node acquires a local slot and splices the two streams (frames forwarded; IPC bytes ↔ shm at the boundary, the one unavoidable copy). Nested streams a worker opens with `parent = call` (`feed.read`) follow the splice back to the origin; `value`, `secret`, `blob.*` are served by the worker's own node. One rule replaces the remote RPC family (`remote_stream_start/next/result/abort/close`, `remote_batch`).
- Logs travel on the call stream, so they are ordered before the result by construction (deletes the `Tap` mechanism, peer.rs:49).
- `WorkerPool` (execution-facing trait) shrinks to `call(CallReq) -> Box<dyn StreamCall>` + `costs` + `fetch_blobs`; `call_rows` = a call with one input frame. Touches `execution/` (out of scope): ~50 lines of adapter change there.
- **Sharded groups** (`count=N` streams): a group is N slots; launch sets `RANK`, `WORLD_SIZE`, `LOCAL_RANK`, `PEERS`; an actor-group call opens one stream per rank and returns rank 0's reply. Replaces `ddp_slot` (pool.rs:735-812) and rank placement special cases.
- **Typed OOM chain:** worker `MemoryError`/CUDA OOM → `ERR{Oom}`; process killed by the RSS monitor or by the kernel (R7) → the slot fails the in-flight call with `Error::Oom`; `batching.rs` halves on `Error::Oom` only. No strings.

New node files: `calls.rs` 380 (WorkerCall, splice, merge rows/yields, OOM mapping), `slots.rs` 350 (one slot table `{proc, job, in_flight, max}`; local process / in-process thread / remote node policies; sharded groups; fused ops; orphan release), `pool.rs` 220 (`WorkerPool`). Python: `worker.py` → `workers/loop.py` 350 (link, dispatch, one driver), `workers/run.py` 380 (row/batched/async/expand/source/stream/actor as input-iterator → output-iterator adapters), `workers/env.py` 330 (capture, seeding, `_SeedOnImport`, `_NodeEnvUnpickler`, code load + module eviction, GPU clock). Kept byte-identical: per-row seeding, unpickler allow-list, module eviction, abandoning a timed-out thread. Bundle unpack leaves the worker (node unpacks once, R8).

## R6. One blob path (+ U3 range reads, U4 per-call temp dirs)

Replaces: processes.rs seven `put_blob*` variants + `blob_path`/`blob_reply`/`read_range`/ `validate_put_blob_path(s)` (~800), pool.rs `put_made_*` (80), peers.rs `serve_blob`, `PeerBlobs`, `UploadIn`, `read_range`, `blob_frame` (~500), data.rs upload/fetch (~300), worker.py `_BlobPaths` + `_put_blobs` (~60).

- Two methods only, served by one handler for workers, clients, peers and FUSE: `blob.read {key, offset, len}` → frames of ≤ 4 MiB (BlockCache / pack-range coalescing in fg-store; one clamp rule, fixing the unbounded peers.rs:1854 variant) and `blob.put {paths}` (same host: the node reads the worker's files directly — no bytes on the link; a client upload streams file bytes into a node temp dir first, then the same call).
- **Per-call temp dir (U4):** the node creates `<cache>/calls/<call-id>/` before `worker.call`, exports it as `TMPDIR`; files a function returns from there are put without a copy (rename into the blob cache); the dir is removed when the call stream closes (FIN, ERR, CANCEL, link drop, process death); a startup sweep removes dirs with no live call. This also replaces `validate_put_blob_path`'s system-path refusal for the common case.
- Worker Path subclass with seekable `RawIOBase` + 256 KiB read-ahead over `blob.read` (U3, Python 150). Optional read-only FUSE (`fuser`, new dep) maps `<fuse_dir>/<hash>` reads to the same `blob.read` (node 220; drop if the owner accepts "optional" = not built).
- Packing small blobs moves to fg-store's existing pack writer (verify; if absent, +150 here).

New: `blobs.rs` 300, `fuse.rs` 220, Python `workers/blobpath.py` 150.

## R7. Plain processes only; one memory mechanism (U1)

Owner decision: workers are always plain processes. Deletes `docker.rs` (199), `kube.rs` (144), `http.rs` (119), `image.rs` (511, daemonless `docker://` envs), launch.rs docker/k3s specs and cgroup/systemd-scope wrapper, `node_slice`, `oom_killed`, `kill_scope`, `reset_unit` (~500 of 582), processes.rs `Container`, `image_env`, `image_binds` (~200). Docker/k3s package `fg node` only (deploy/ files).

- Spawn: `setsid` + `PR_SET_PDEATHSIG` + `oom_score_adj=1000` (written in `pre_exec`, replacing the `choom` wrapper) + scrubbed env + `CUDA_VISIBLE_DEVICES`. The node sets `PR_SET_CHILD_SUBREAPER`, so descendants that escape the process group re-parent to the node and stay attributable.
- **RSS monitor (U1) is the only enforcement:** every 200 ms sum `/proc/<pid>/statm` over each worker tree; above `memory=` → mark `Oom`, SIGKILL the group. A worker that dies by SIGKILL the node did not send is also `Oom` (oom_score_adj makes workers the kernel's first choice). Works identically with or without writable cgroups (architecture §4); cgroup limits are only read (core/memory.rs) for sizing.
- Throttle at 80% RSS / temp disk / ingest queue (U2 part) reads the same samples.

New: `procs.rs` 380 (process table, spawn, admission under budget, idle reaper, explicit stop refusing held processes, orphan kill), `rss.rs` 150 (U1 + throttle signals). Risk: 200 ms sampling misses sub-200 ms spikes; those end as kernel OOM kills, which are classified `Oom` by the SIGKILL rule, so split/retry still happens.

## R8. Host: one control router, one ticker, env/bundle once

Replaces host.rs (2,939: `run` is one ~680-line function; `register`/`register_remote` duplicates; `NodeLink`/`Control`/`Uplink`/`CoordLink`/`ControlPlane` = four link wrappers; `dispatch_incoming_frame` 330), peers.rs accept loops + `client_request` (~700), budget.rs (249), wait.rs (115), check.rs (189), env.rs (371), bundle.rs (251, hand PAX parser), batching.rs (837).

- Coordinator link = one `Link`; leases, cancel, job-done, committed, shrink, index pages, secret revoked, peers are `OPEN` methods on one `Router` table (the same type that serves peers, clients and workers — one accept loop, one table, per-role allow-list from `Hello`). Publish and progress are long-lived streams (resume on rejoin via R2), so the publish pipe and uplink wrappers vanish. Progress every 1 s stays the application-level liveness signal.
- One `tokio::select!` ticker: progress, store probes, `fg update` follow, disk LRU sweep, disk mirror sync. `wait.rs` folds into a 20-line `warn_after` helper.
- Env: uv env per lock digest (`.fg-ready`) only. Bundle: unpacked once by the node with the `tar` crate (new dep; whiteout/escape checks kept), path passed in `worker.call` meta; worker.py no longer unpacks (duplicate #7 in the inventory).
- Secret preflight (U5): `secrets.check` method answered by unsealing with the node key, called by the coordinator before leasing.
- `profile=` sizing (U2): one function `slots_for(profile, cgroup cpu/mem, gpus)` + implicit worker creation + live grow/drain hooks in `procs.rs`.
- Actor serving waits on `Notify` (removes the 50 ms poll, peers.rs:978).

New: `host/join.rs` 250, `host/control.rs` 350 (router, jobs, secrets, lease start/fail), `host/project.rs` 320 (store open, leased credentials, Lance writer budget, siblings), `host/ticker.rs` 300 (loops + disk budget), `serve.rs` 300 (data-port methods: sql, sizes, sample, storage, has_blobs, worker_jobs, stop_worker), `sql_stream.rs` 200, `actors.rs` 150, `env.rs` 250 (uv env + bundle), `sizing.rs` 200 (U2 + U5), `batching.rs` 400, `check.rs` 130.

## Shared wire types

`control.rs` (914) + `graph.rs` (703) are shared with coordinator, store and the Python spec builder. With the enum gone, payload structs live in `types/control.rs` 380, `types/lease.rs` 300 (the four range types → one `Range<K>`), `types/graph.rs` 380 (merge `ArgValue`/`InitValue`, drop single-use accessors). Keep one JSON-schema round-trip test against `graph/spec.py`.

## Totals

| Area | Today | Proposed | Files |
|---|---:|---:|---|
| Link (frame, streams, sockets, api, net, tls, relay, shm) | 6,324 (protocol minus types) | 2,110 | 8 |
| Wire types | 2,101 (control, graph, message) | 1,060 | 3 |
| Node host / serve / sql / actors / ticker / project | ~5,900 | 1,870 | 7 |
| Worker calls, slots, pool, batching | ~4,900 | 1,350 | 4 |
| Processes, RSS, sizing, env/bundle, blobs, check | ~3,300 | 1,410 | 6 |
| FUSE (optional) | 0 | 220 | 1 |
| Python worker (+ Path range class) | 2,142 | 1,210 | 4 |
| **Total** | **24,650** | **~9,230** | 33 |

Without FUSE: ~9,010, which meets the ~9k budget; counting the shared wire types (1,060) with the coordinator area would leave headroom of about 1k for estimate error.

## Requirement checks

| Requirement | How it holds |
|---|---|
| Zero copy on one machine | Same copy count as today: one copy into the memfd arena (zero with `Ref`), read-only mapping on the receiver, `Release` via ACK. The segment fallback becomes "wait for arena space", not a copy. |
| 150 ms WAN throughput | Credit 64 MiB/stream, 256 MiB/link ≥ BDP up to ~14 Gbit/s; striping over up to 64 sockets sized by unacked bytes (today's 3 MiB/conn rule); `NOTSENT_LOWAT` keeps control latency low. Must be benchmarked under netem before deletion of the old Pipe. |
| Liveness | Keepalive/`TCP_USER_TIMEOUT` table kept; socket drop → resend unacked; link drop → session resume; 1 s progress stays the app-level signal; worker death via socket EOF + `waitpid`. |
| Exactly-once / order | Per-stream seq, receiver drops `seq < next`, sender retains until ACK (bounded by credit). |
| OOM split/retry | Typed `Error::Oom` from three sources (Python OOM, RSS monitor kill, foreign SIGKILL) → batching halving. |
| Bounded memory | Credit and link budget bound every stream; arena bounded; no unbounded incoming queues. |
| Relay / mTLS / sessions | Kept (R3); sessions bound to cert. |
| Security | Unpickler allow-list, env scrub, tar escape checks, cert-bound sessions kept verbatim. |

## Risks

1. **Throughput regression at 150 ms** is the main risk: fixed credit + `NOTSENT_LOWAT` + socket growth replace a tuned BW×RTT estimator. Gate: netem 150 ms, 0% and 1% loss, ≥ 75–80% of today and of line rate, before deleting `pipe.rs`.
2. **Resume semantics:** the sender must retain unacked frames across a full redial; if a peer process restarts (new `process_start`) every stream fails and lease re-run recovers, as today.
3. **Cross-crate ripple:** coordinator (`server.rs` `NodeControl`), apps/py (`WorkerLink`, client `Control`) and `execution/` (`WorkerPool` trait) must move to the Link API in the same change; their line drops are not counted here.
4. **memfd arena** needs the Python tensor registration path updated (or keep named `/dev/shm` files, +60 lines).
5. **Escaped worker descendants** without cgroups are tracked through the subreaper; a process that re-parents and changes session is still found (ppid = node) but cannot be attributed if two workers' orphans exist — kill both groups' strays on either's OOM (conservative).
6. **Splice for remote workers** adds one hop for stream feeds (same as today's proxy).
7. **Estimate confidence ±20%** per file; the host/project and disk-mirror code were read through signatures, not line by line.
