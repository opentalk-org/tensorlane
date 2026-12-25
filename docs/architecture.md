# Tensorlane architecture

An edit to one column should cost as little as the work that actually depends on it. That requires separating the meaning of a computation from the version of its inputs, its execution and its physical storage.

## Planning and reads

```text
                  tl-coord::Project
                  /               \
         plan(Plan)              sql(branch, Query)
             |                          |
     open proposed Git tree      protect branch head
             |                          |
             +---- tl-lang::Frontend ---+
                  Compilation
                { graph, names }
             |                          |
  bind targets and cache rules   rebind archived names
  read selected seed metadata    resolve stored ports
             |                          |
  tl-plan::derive_keys           tl-sql::DataFusion
             |                          |
  tl-store::Catalog::probe       lazy projected scans
             |                          |
  tl-plan::finalize_plan         protected Arrow stream
             |                          |
       ExecutionPlan                QueryResult
             |
   tl-api::PlanSummary
```

| Stage | Decision | What must stay outside |
| --- | --- | --- |
| Compile | Which typed values and functions does the frozen source describe? | Store access, scheduling, credentials |
| Plan | Which logical invocations are missing for the selected targets? | Payload reads, placement and side effects |
| Execute | Where can each ready unit run, and which outputs are safe to publish? | Changes to the meaning of the graph |

The planner derives keys, yields one batched metadata request and finishes from the supplied facts. This keeps policy pure while allowing the owner to coalesce I/O. A historical query instead binds the archived source and aliases to protected stored ports. See [preparation](runtime.md#preparation) and [historical reads](runtime.md#historical-reads).

## Process boundaries

```text
tl launcher
   +-- init, check, fmt, lsp --> tl-cli --> repository and language tools
   |
   +-- plan, sql --> tl-cli::Session --> tl-net (Unix socket)
                                             |
                                      detached tl process
                                             |
                                  tl-server session and registry
                                             | direct Rust call
                                      tl-coord::Project
                                             |
                                 Git, catalog and query services
```

### Assembly

```text
Local    [tl client] ── host.sock ── [private host: owner ⇄ embedded node]
                                                   │              │
                                                catalog       disk or R2

Hosted   [tl client] ── TLS ── [server: auth → owner] ── TLS ── [joined node]
                                                │                    │
                                           Git + catalog        peers + bucket
```

The client submits intent. On Linux, the local `host.sock` link transfers large SQL/Inspect Arrow batches, plan responses and `edit` uploads over sealed `memfd` shared memory mapped read-only (the same mechanism used between a node and its worker processes), with plain Unix socket fallback for small frames and non-Linux hosts. The server authenticates the connection and selects one owner per store. A multi-project `tl ui --scan` plays the server's part locally: it attaches to a store's live owner, as `tl` commands do, and becomes the owner, serving that store's `host.sock`, only when no owner is live. A local owner names its canonical checkout in the handshake, and a client refuses an owner of another checkout. The owner rechecks authority on resolved resources. Colocated components call each other directly. A remote deployment adds transport at process boundaries while sharing local execution semantics.

The coordinator owns admission, placement, subscriptions and the accepted event journal. Workers exchange values and upload directly. The coordinator needs identities, grants, receipts and progress, never a per-row callback.

## Storage boundaries

```text
                  project owner
                /       |      \
       retained Git   catalog   grants and receipts
                        |                |
                refs → commits      node ⇄ node
                         |            |      |
                   shared roots       |      |
                         └─ extents → disk or R2
```

Git pins the source. The catalog binds versions to immutable data. A [commit](storage.md#publication) makes a complete result visible. Physical relocation can change where bytes live without changing the value a consumer observes.

### Multi-store dependencies

A store owns its refs and reclaims its own objects. A dependency can outlive a branch move in another store, so record the upstream store identity, commit, Git revision and immutable roots at resolution time. Never reinterpret an upstream name against the destination catalog.

| Operation | What the consumer can rely on |
| --- | --- |
| Fetch | A read-only pointer to a pinned upstream version. Lazy reads still require upstream authority and availability. |
| Pull | A verified local copy of the selection. A SQL slice has a distinct identity. |
| Push | A conditional destination update after the receiver verifies provenance and obtains every missing dependency. |

For a lasting dependency, secure retention at the origin or copy it to a store of sufficient durability. Check permissions at each origin and report cross-region and cross-provider egress during planning. A transfer must not grant access to other columns sharing the same pack.

## Optimization firewall

| Change | Owner | Invariant |
| --- | --- | --- |
| Coalesce probes and overlap independent work | Coordinator | Same selected work, lease checks and publication fences |
| Change vector width, concurrency or worker reuse | Node and execution driver | Same logical identities, results and per-parent recovery |
| Change packing, indexes, caches or upload layout | Store and storage providers | Same `UnitKey`, `ArtifactId` and receipt semantics |
| Change carrier, pooling or framing | Transport | Same authenticated operation, ordering and bounded credit |

Schedule independent stages as soon as their prerequisites are satisfied. If A feeds C and B feeds D, a blocked upload from A must leave B and D free to finish. A provisional value can feed a replayable consumer, but cannot establish a durable cache hit.

## Operation calls

For `reconcile(orders.amount, payments.amount cogroup by orders.user_id == payments.uid)` the compiled graph contains these slots.

| Slots | Meaning |
| --- | --- |
| `pos:0`, `pos:1` | Amount projections, delivered as a list and an iterator |
| `group:0`, `group:1` | Independent source rows |
| `group:0.by:0`, `group:1.by:0` | First key column in each domain |

Partition membership and delivery are separate decisions. Two arguments in one domain share row alignment but have independent cursors. Two domains can have different lengths and an empty side. Bind each [logical invocation](storage.md#invocation-scopes) to the projections it actually consumes.

## Source handoff

A run captures the frozen selection under a unique Git ref, including on a full hit. Check the tree, locks, origins and expected plan hash before leasing work. See [Git integration](requirements.md#git-integration) and [crate boundaries](crates/README.md).
