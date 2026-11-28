# Fieldgraph Architecture

This document summarizes Fieldgraph's process topology, data path, wire protocol, and storage layout.

## 1. Processes

```
+--------------+   graphs, status,    +----------------------+   leases,   +----------------------+
| client       |   SQL metadata  <--> | coordinator          |  <------->  | node runtime         |
| (Python)     |                      | `fg server`, Rust    |   commits   | `fg node`, Rust,     |
| never holds  |                      | Postgres / SQLite    |             | one per machine      |
| table data   |                      | no per-row state     |             +----------+-----------+
+------+-------+                      +----------+-----------+                        | FGP over shm,
       |                                         | manifests,                         | socket, or TCP
       | direct data conn (SQL, blobs,           | compaction,             +----------+-----------+
       | uploads, actor calls; TLS-relayed       | indexes                 | workers (Python or   |
       | through coordinator if unreachable)     v                         | any FGP process)     |
       +------------------------> +--------------------------------------+ +----------------------+
                                  | object store: Lance tables & blobs   | <--------+
                                  | (S3, R2, GCS, or local dir)          |
                                  +--------------------------------------+
```

- **Client (`python/fieldgraph`, `apps/py`):** Builds graphs, computes op keys from reached code and package versions, submits jobs, and streams SQL results or actor calls. Never materializes full tables.
- **Coordinator (`crates/coordinator`, `fg server`):** Owns projects, recipes, versions, jobs, leases, and commit sequencing in SQLite/Postgres. Holds zero per-row state and serves no bulk table data (only catalog-backed system tables and end-to-end TLS data relay when needed). Runs background compaction, GC, and size-tiered B-tree indexing (`__fg_id_idx`, `hash_idx`, `__fg_key_idx`).
- **Node runtime (`crates/node`, `fg node`):** Runs leased stages as bounded pipelines, spawns workers (`process`/`docker`/`k3s`), manages local `BlockCache` (`FG_DISK_CACHE`), writes data files and blob packs to object storage, and pipelines commits (`NodePublisher`) to the coordinator.
- **Workers (`python/fieldgraph/workers`):** Speak FGP over shared-memory Arrow arena, Unix socket, or TCP/TLS; execute user functions, generators, classes, and actors on Arrow batches.

## 2. Row Path

```
input table / upstream edge
   |
   v  (fragment/row lease + Pace backpressure)
stage reader  -->  coverage check  -->  op cache probe (__fg_key_idx / parallel unindexed scan)
                                           |                         |
                                      cache hit                  cache miss
                                           |                         |
                                           v                         v
                                 ExpandOp CommittedMeta       dynamic batcher (fg.Batch)
                                 (O(parents) skip/replay)            |
                                           |                         v
                                           |                   worker (FGP shm/TCP)
                                           |                         |
                                           +------------+------------+
                                                        v
                                           reorder buffer (if ordered)
                                                        |
                                                        v
                                           NodePublisher -> R2 multipart PUT -> coordinator commit
```

## 3. Crate Dependency DAG

Dependencies point strictly one way (no cycles):

```
apps (fg, py)
  -> coordinator, node
    -> store (catalog, auth, tables, cache, sql, system, partitions, blobs, gc)
      -> graph (specs, shapes, streaming resume)
        -> protocol (FGP frames, Pipe, Peer, shm/Unix/TCP-TLS transport)
          -> core (ids, BLAKE3 keys, config, memory budget, errors)
```

## 4. Storage Layout

```
<store_root>/
  _fieldgraph.json              # store marker
  tables/<table>.lance/         # ordered versioned Lance datasets
  cache/<op>.lance/             # per-op cell caches (__fg_key, value, __fg_index, _job)
  blobs.lance/                  # content-addressed blob index (hash -> pack, offset, len)
  blobs/<pack>.pack             # immutable packed blob objects
  system/{calls,calls_recent,errors,logs}.lance/
```

- All Lance `take_rows`/`take` reads go through bounded parallel chunking (`TAKE_ROWS_CHUNK = 8,192`, `TAKE_CONCURRENCY = 8`) with adaptive bisection on Arrow 32-bit offset overflow.
- All uploads > 16 MiB stream through concurrent 16 MiB multipart `StorePut` with a 64 MiB window floor.
- Coordinator `incoming` frame dispatch runs `Message::Ack` and `Message::Published` inline while executing control handlers sequentially on a bounded FIFO queue.
- TCP sockets use 10 s liveness on loopback and 30 s `TCP_USER_TIMEOUT`/keepalive on remote WAN links.
