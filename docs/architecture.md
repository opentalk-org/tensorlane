# Tensorlane Architecture

An edit to one column should cost no more than the work that depends on it. That requires separating the meaning of a computation from its input versions, execution placement, and physical storage.

## Layers and Boundaries

```text
Clients    CLI, Python/Rust/JS SDKs, Workbench UI, Editors (LSP)
              │ HTTP / Unix / stdio (`tl-api`)
App        tl (top-level composition binary wiring app/, worker/, engine/)
           tl-server (thin stateless HTTPS, auth, UI, apps, optional R2 edge proxy) -> tl-engine, base/
           tl-gateway (pgwire, Prometheus, OTLP) -> tl-engine, tl-sql, base/
           tl-cli, tl-client, tl-app
              │
Worker     tl-worker, tl-python (standalone), rs-worker, rs-worker-derive
              │ -> engine/{tl-tables, tl-sql, tl-exec, tl-mesh}, kernel/, base/
Engine     tl-engine (single orchestration door: run, edit, sql, share, gc)
              ├── engine/   tl-plan | tl-sql | tl-exec | tl-tables | tl-mesh
              └── lang/     tl-syntax, tl-leaf, tl-lang  (tl-lsp stays outside tl-engine)
              │
Kernel     tl-objects (Local/S3/R2/GCS) | tl-refs (ObjectRefs / 3-table PostgresRefs) | tl-storage (Packs, Slab, CoW B+Tree)
              │
Base       tl-core, tl-source, tl-run, tl-graph, tl-api, tl-repo, tl-columns, tl-types
```

Inside `engine/`, sibling crates never import each other; only `tl-engine` connects them, and `engine/` never imports `worker/`. See [crate boundaries](crates/README.md) and [NEXT.md](../NEXT.md).

## Planning and Reads

| Stage | Decision | What stays outside |
| --- | --- | --- |
| Compile (`tl-lang`) | Which typed values and functions does the frozen Git source describe? | Store access, scheduling, credentials |
| Plan (`tl-plan`) | Which logical invocations are missing for the selected targets? | Payload reads, placement, side effects |
| Execute (`tl-mesh` + `tl-worker`) | Where does each ready unit run, and which outputs are durable to publish? | Changes to graph semantics |

The planner derives deterministic `unit_key`s, issues one batched `Refs::batch_get` cache probe, and finishes purely from the returned facts. Historical reads (`@ref`, `FOR VERSION AS OF`) resolve archived `Commit.names` and `keep_map` directly from immutable `commits/<hash>.cbor`. See [cache checks](storage.md#cache-checks).

## Deployment Topology

```text
Local    [tl single process: tl-server + tl-engine + local tl-worker]
                                   │                    │
                              .tensorlane/        memfd / CUDA IPC

Hosted   [CLI / SDK / UI] ── HTTPS ── [tl-server (stateless, N replicas)]
                                              │
                                       [P2P Peer Cluster (VPC)]
                                        ├── Per-Run Owner (in-memory DAG queue + locality)
                                        ├── Peer ⇄ Peer (TCP/QUIC mTLS + NVMe slab)
                                        └── Async R2/S3/GCS (+ ObjectRefs or 3-table PostgresRefs)
```

- **Local execution & UI attach:** Local `tl` commands run `tl-engine` directly in-process over lock-free `ObjectRefs` (zero directory `flock` or socket files inside `.tensorlane/`). If `tl ui` or `tl app` is active, it listens on `~/.cache/tensorlane/owners/<store_id>.sock` so CLI commands share live run events and apps automatically; otherwise CLI runs execute standalone (or spawn a detached child for `--detach`).
- **Thin stateless `tl-server`:** Handles public HTTPS, authentication/tokens, KEK-encrypted secrets, Workbench UI, `tl app`, and (for untrusted multi-tenant pools) a stateless R2 edge proxy. Holds zero database locks or coordinator state: N replicas discover VPC peers via `refs/peers/*` and load KEK-wrapped AEAD control state (`refs/control/{tokens,revocations,secrets,ca}`) with a `<= 1s` conditional-GET cache for `< 2s` edge-proxy revocation. During preflight, `tl-server` decrypts only the run's declared secrets and passes them over mTLS via `tl-engine` -> `tl-mesh` (never sending `TL_KEK_FILE` to workers).
- **Per-run ownership (Ray-style):** Every cluster node runs the same peer binary inside the private VPC with no public ports. Whichever peer accepts a run acts as its per-run owner, holding the DAG ready queue, completion state, and `pack_id -> [peers]` locality map in memory while workers enforce local CPU/GPU/RAM admission.
- **Same-host & cross-host transport:** Contiguous light `1->1`/filter ops fuse in-process in RAM; cross-runtime same-host ops use Linux sealed `memfd` or CUDA IPC; cross-node transfers and `Reduce`/`Cogroup` hash-shuffles stream directly Peer -> Peer over `PeerLink`.

## Storage Boundaries

```text
                  tl-engine / Per-Run Owner
                /             |             \
       retained Git       tl-refs         tl-storage
                     (CAS refs/* +      (Packs, NVMe Slab,
                      kv_cache)          CoW B+Tree manifests)
                             |                   |
                     commits/<hash>        ObjectRouter
                             └─────────────► Local / R2 / S3 / GCS
```

Git pins the source. `tl-refs` atomically advances branch/tag/run/share pointers via CAS. Immutable `.pk` packs, `.mpk` manifest pages, and `.blob` objects hold all payloads. See [storage design](storage.md).

### Multi-Store and Sharing

Every `Commit` maps compact `origin_idx: u16` to content-addressed `u64` origin IDs (`BLAKE3(origin_url)`).

| Operation | What the consumer gets |
| --- | --- |
| `fetch` | Read-only pinned reference to an upstream store commit. Lazy reads stream from the upstream bucket once, cache in cluster NVMe, and share P2P. |
| `pull` | Verified mirror of missing immutable objects into `origin_idx == 0`. A `--slice` gets its own commit ID. |
| `push` | Transfers Git + missing immutable objects, verifies BLAKE3 hashes, and executes one atomic `cas` on the destination ref. |
| `share` | Materializes filtered/edited rows and copies+rewrites referenced blobs into `shared/<share_id>/` (rooted by `refs/shares/*`) with a read-only prefix token. |

## Optimization Firewall

| Change | Owner | Invariant |
| --- | --- | --- |
| Coalesce probes, fuse stages, overlap independent work | `tl-mesh` + `tl-engine` | Same selected work, `read_set` checks, and atomic publication |
| Change vector width, micro-batch size, or worker reuse | `tl-worker` + `tl-exec` | Same logical identities, results, and per-parent recovery |
| Change packing, B+Tree layout, slab cache, or codec | `tl-tables` + `kernel/` | Same `UnitKey`, `ArtifactId`, 52B descriptor layout, and receipt semantics |
| Change `PeerLink` carrier (TCP/QUIC/`memfd`) or HTTP/2 pool | `tl-objects` + `tl-mesh` | Same authenticated operation, ordering, and bounded backpressure |

Schedule independent stages as soon as their prerequisites are satisfied. A stalled upload for A must never block unrelated stage B. Provisional or partial outputs never enter the cache or advance a branch.

## Operation Calls

For `reconcile(orders.amount, payments.amount cogroup by orders.user_id == payments.uid)` the compiled graph contains:

| Slots | Meaning |
| --- | --- |
| `pos:0`, `pos:1` | Amount projections, delivered as a list and an iterator |
| `group:0`, `group:1` | Independent source rows |
| `group:0.by:0`, `group:1.by:0` | First key column in each domain |

Partition membership and delivery are separate decisions. Two arguments in one domain share row alignment with independent cursors. Two domains can have different lengths or an empty side. Bind each [logical invocation](storage.md#invocation-scopes-and-output-completion) to the projections it actually consumes.

## Source Handoff

Every run captures the frozen selection under a unique Git ref. Check the tree, `tl.lock`, origins, and expected `plan_hash` before dispatching work. See [Git integration](requirements.md#git-integration) and [crate boundaries](crates/README.md).
