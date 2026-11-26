# Network and OS risks, checked on this host (2026-11-25)

Read from `/proc/sys` and the code; nothing was run beyond reading those values.

| Setting | Value here | Effect |
|---|---|---|
| `net.ipv4.tcp_slow_start_after_idle` | 1 | after a connection is idle longer than its RTO (≥ 200 ms + RTT), cwnd restarts at 10 segments (~14 KB): the first big message after a pause pays slow start again |
| `net.ipv4.tcp_wmem` max | 4 MiB | autotuned send buffer per socket is at most 4 MiB: one connection carries at most 4 MiB / RTT = 28 MB/s at 150 ms, 210 MB/s at 20 ms |
| `net.core.wmem_max`, `rmem_max` | 4 MiB | `SO_SNDBUF`/`SO_RCVBUF` set by the program are capped here too; no unprivileged way past it |
| `net.ipv4.tcp_rmem` max | 32 MiB | receive side autotunes higher; the send side is the limit |
| congestion control allowed | reno, cubic | `TCP_CONGESTION=bbr` per socket is not allowed |
| `tcp_notsent_lowat` | unlimited | no effect on throughput; latency of small messages behind big ones on one connection is |

Code: `crates/protocol/src/transport/net.rs:171`, `:415` set only `TCP_NODELAY`; no buffer or
congestion options anywhere (`grep set_send_buffer|SO_SNDBUF|socket2` finds none).

Invariant #45 (notes-digest) rules out changing kernel settings. Rented nodes may differ;
the design must not depend on these values either way.

## What the rewrite does

1. **Bulk transfers stripe over k connections** inside the `Pipe`: k = ⌈bandwidth × RTT / 4 MiB⌉,
   measured from the Pipe's own acks (at 1 GB/s and 150 ms: k = 36; at 10 Gbit/s: 45). Small
   messages (leases, publishes, acks, progress) use their own connection so they never queue
   behind bulk bytes. The store side already gets parallelism from ranged GETs and multipart
   parts; the same k sets their in-flight count.
2. **Messages on the path stay small**: the lease names the graph and code by hash (cached on
   the node), so it fits the restart window (10 segments ≈ 14 KB) and costs one one-way trip
   even after idle. Today's lease is 49 KB (O6) and pays about 3 extra RTTs.
3. **No keep-warm traffic.** Sending filler to dodge the idle restart is unreliable (Linux also
   shrinks cwnd for application-limited senders) and costs bandwidth; striping and small path
   messages make the restart irrelevant. Unverified: exact cwnd after application-limited
   periods; not needed for the design.

## Settled by a second source read (2026-11-25, review-1 B7, review-2 N3)

Read only; nothing was run. Crate versions from `Cargo.lock`: object_store 0.14.2 (Lance and
fg-store) and 0.13.2 (DataFusion's file providers only, `Cargo.toml:38–40`), reqwest 0.13.5
(under object_store 0.14.2) and 0.12.28 (under 0.13.2), hyper-util 0.1.21, rustls 0.23.46.
Prefix `R/` = `~/.cargo/registry/src/index.crates.io-1949cf8c6b5b557f/`.

Correction to `risks-lance.md` line 17: fg-store links object_store **0.14.2**, not 0.13.2
(`Cargo.toml:38`, `object_store = { version = "0.14" ... }`; `crates/store/Cargo.toml:37`).
Only DataFusion's external-table providers use 0.13.2 (`Cargo.toml:40`,
`crates/store/src/sql/external/mod.rs:100–106`).

### N1. How long a store connection stays pooled, and how to change it

- **Question.** After an idle pause, does the first store request reuse a pooled connection,
  and how can Fieldgraph set the idle time?
- **Source.**
  - object_store `ClientOptions::default()` leaves `pool_idle_timeout: None` and
    `pool_max_idle_per_host: None`, and sets `http1_only: true`
    (`R/object_store-0.14.2/src/client/mod.rs:397–398`, `:406`).
  - `ClientOptions::client()` passes the timeout to reqwest only when it is set
    (`:921–923`). Its doc says "Default is 90 seconds enforced by reqwest" (`:749–754`).
  - reqwest's default: `pool_idle_timeout: Some(Duration::from_secs(90))`,
    `pool_max_idle_per_host: usize::MAX`, `tcp_keepalive: Some(15 s)`, interval 15 s,
    3 retries (`R/reqwest-0.13.5/src/async_impl/client.rs:302–306`; same values in
    reqwest-0.12.28 `:301–305`). reqwest has no limit on active connections per host
    (its only pool setters are `pool_idle_timeout` `:1498` and `pool_max_idle_per_host` `:1509`).
  - hyper-util drops a pooled connection on checkout when
    `now − idle_at > timeout` (`R/hyper-util-0.1.21/src/client/legacy/pool.rs:299–316`,
    `Expiration::expires` `:771–776`), and a background task evicts expired ones
    (`:424–450`, `clear_expired` `:482–497`).
  - Lance builds its S3 client from storage options: `client_options()` copies only
    `headers.*` keys (`R/lance-io-13.0.0/src/object_store.rs:1778–1797`), then every storage
    option that parses as an `AmazonS3ConfigKey` is applied with `with_config`
    (`R/lance-io-13.0.0/src/object_store/providers/aws.rs:136–139`, `as_s3_options` `:632–640`).
    An unknown S3 key falls back to a `ClientConfigKey` (`R/object_store-0.14.2/src/aws/builder.rs:562–564`,
    applied at `:692–694`). So the storage option `pool_idle_timeout` (or `aws_pool_idle_timeout`)
    reaches reqwest. Lance also copies matching environment variables into the options
    (`with_env_s3`, `aws.rs:198`, `:619–630`). The connector calls `options.client()`
    (`R/object_store-0.14.2/src/client/http/connection.rs:310–311`; Lance wraps it,
    `R/lance-io-13.0.0/src/object_store/throttle.rs:663–676`).
  - fg-store's own client: `AmazonS3Builder::from_env()` (`crates/store/src/layout.rs:750`)
    applies every `AWS_*` variable as a config key (`R/object_store-0.14.2/src/aws/builder.rs:606–617`);
    the store-credentials path applies only `LOCATION_OPTIONS` (`layout.rs:730–735`). Neither
    sets a pool option today (no `pool_idle`/`ClientOptions` in `crates/` or `apps/`, grep).
  - Which client table I/O uses: Fieldgraph does not hand Lance its own store. It passes
    `ObjectStoreParams { object_store_wrapper: BlockWrap, storage_options_accessor }`
    (`crates/store/src/layout.rs:302–313`), and `BlockWrap::wrap` puts `Cached` around the
    store **Lance built** (`crates/store/src/disk.rs:551–557`). So table and cache I/O goes
    through Lance's `AmazonS3Builder`/`GoogleCloudStorageBuilder` and its client options;
    `storage_options_accessor` is set only when the store has its own credentials
    (`layout.rs:307–311`), otherwise Lance reads options from the environment only.
  - GCS: Lance applies every `GoogleConfigKey::Client` option to the object client
    (`R/lance-io-13.0.0/src/object_store/providers/gcp.rs:153–169`, `:252–260`); fg-store's
    `GoogleCloudStorageBuilder::from_env()` applies `GOOGLE_*` variables, and an unknown
    `google_` key falls back to a client key (`R/object_store-0.14.2/src/gcp/builder.rs:293–308`, `:240–242`).
  - Lance keeps one object store, and so one connection pool, per (prefix, params), but holds
    it by `Weak` (`R/lance-io-13.0.0/src/object_store/providers.rs:121`, `:293–333`): when no
    open `Dataset` holds it, the store and its pool are dropped. The params part of the key
    compares the wrapper by allocation pointer and the options accessor by `accessor_id()`, a
    hash of the static options (`R/lance-io-13.0.0/src/object_store.rs:440–463`, `:466–497`;
    `object_store/storage_options.rs:606–625`). Fieldgraph's `BlockWrap` is one `Arc` per `Store`
    (`layout.rs:216–218`), so opens of one store share a pool; a store whose credentials
    rotate gets a new key, and so a new pool, each time its option values change.
- **Answer.** A store connection idle for more than **90 s** is dropped; the next request dials
  a new one. Below 90 s it is reused and pays only the slow-start restart above. Set it with
  `ClientOptions::with_pool_idle_timeout(d)` (`R/object_store-0.14.2/src/client/mod.rs:754`),
  or the storage option / env `pool_idle_timeout = "<humantime>"` for Lance's clients. The
  pool also dies when the last `Dataset` on that prefix is dropped.
- **Plan change.**
  - interfaces §2.3 (`fg-store` store construction) and §6.7: every store client sets
    `pool_idle_timeout` to the project idle time (`idle_after`, 5 min) or longer: fg-store's
    `locate` with `ClientOptions::with_pool_idle_timeout`, and `object_params` always sets a
    `storage_options_accessor` holding `pool_idle_timeout` (today it sets one only for stores
    with credentials). Setting it in code, not by `AWS_POOL_IDLE_TIMEOUT`/`GOOGLE_POOL_IDLE_TIMEOUT`,
    covers S3 and GCS the same way. The coordinator and nodes keep one `Dataset`
    (or one `Arc<ObjectStore>`) per store prefix open so the pool is not dropped (it already
    keeps the head `Dataset`, risks-lance R3 (d)).
  - latency-jobs X6 and interfaces §9.3: an "after idle" store request is one of two cases:
    idle < pool timeout → slow-start restart only (as counted today); idle ≥ pool timeout or a
    pool that was dropped → new connection, N2 below. Every after-idle case must state which.

### N2. Cost of a new store connection (TCP + TLS)

- **Question.** What does a request on a new connection cost before its first byte?
- **Source.**
  - object_store uses HTTP/1 only by default (`client/mod.rs:406`, `:945–946`): one request per
    connection at a time, so n parallel requests with fewer than n idle connections dial the rest.
  - reqwest's rustls client: TLS early data off by default
    (`R/reqwest-0.13.5/src/async_impl/client.rs:377`; the flag is used only for HTTP/3, `:849`);
    rustls `enable_early_data` "The default is false" (`R/rustls-0.23.46/src/client/client_conn.rs:224–227`,
    `R/rustls-0.23.46/src/client/builder.rs:180`). Resumption keeps 256 sessions in memory
    (`client_conn.rs:530–541`), which saves certificate checks but not a round trip without
    early data.
  - TCP: the connect is one round trip (SYN, SYN-ACK) before the client can send its TLS
    ClientHello; a TLS 1.3 handshake without early data is one more round trip before the
    request can be sent (protocol fact, RFC 8446 §2; not in the host's files). A server that
    negotiates TLS 1.2 needs 2 handshake round trips (a resumed 1.2 session needs 1): the
    version is the server's choice, so the cost depends on the provider (S3, R2 and GCS offer
    TLS 1.3; unverified from source).
- **Answer.** A request on a new connection costs **+2 round trips** of its link before its own
  round trip with TLS 1.3 (+3 with a full TLS 1.2 handshake): +300 ms at 150 ms, +340 ms on node↔store at 170 ms, +40 ms on coordinator↔store at
  20 ms. The new connection starts at the same 10-segment window as a restarted one, so the
  slow-start extra round trips of X6 come on top for objects over 14.6 KB. Parallel requests dial
  in parallel: a wave pays the +2 once, not per request. The pool keeps every idle connection
  (`pool_max_idle_per_host` unlimited), so a wave needs new dials only when it is wider than the
  widest wave of the last 90 s (or of the pool timeout set by N1).
- **Plan change.**
  - latency-jobs X6 and interfaces §9.3: add the +2 RTT rule for "idle ≥ pool timeout".
    With N1's setting (pool timeout ≥ project idle time) **and** a provider that keeps idle
    keep-alive connections that long (open, below), the gate cases "after idle" (idle past the
    RTO, under 5 min) reuse connections and keep today's counts; if the provider closes them
    sooner, each after-idle case adds +2 round trips on each store link it uses (LJ052 C 1,200 →
    1,500, a miss; LJ005 C 1,350 → 1,650, at the limit); a project idle for longer
    pays +2 RTT once per store link on its first wave (LJ005, LJ052, LJ015 and every boot after a
    long idle). review-1 B7's recount applies only to that longer idle.
  - Waves wider than any recent wave (a first commit of 19 data ∥ 19 txn PUTs) pay +2 RTT on
    their extra connections. interfaces §5.3: the coordinator's store client warms nothing;
    the count stays as stated, but the case files must name the first-wave dial at job start
    after a long idle.
- **Still open, needs the provider's documentation or one run:** whether S3, R2 or GCS close
  idle keep-alive connections from their side before 90 s or 5 min. The source cannot say; if a
  provider closes earlier, the +2 RTT applies from that time.

### N3. `SO_RCVBUF` and receive autotuning (review-2 N3)

- **Question.** Does setting `SO_RCVBUF` (interfaces §2.1 "Sockets") turn off receive
  autotuning?
- **Source.** This host has no kernel source, no `Documentation/networking/ip-sysctl.rst` and no
  man pages (`/usr/src`, `/usr/share/man/man7`, `/usr/share/doc` are absent; `find / -name
  'ip-sysctl*'` finds nothing). `/proc/sys/net/ipv4/tcp_moderate_rcvbuf` = 1, so receive
  autotuning is on for sockets that do not set a size; `tcp_rmem` = 4096 131072 33554432,
  `rmem_max` = 4194304. The kernel's UAPI lock bits exist in the vendored bindings:
  `SOCK_SNDBUF_LOCK = 1`, `SOCK_RCVBUF_LOCK = 2` (`R/linux-raw-sys-0.12.1/src/x86_64/net.rs:903–904`).
- **Answer.** unverified on this host: the statement "setting `SO_RCVBUF` locks the buffer and
  turns off autotuning" is in socket(7) and ip-sysctl.rst, which are not present here. What the
  host does show: an unset receive buffer may autotune to 32 MiB, while an explicit `SO_RCVBUF` is
  capped by `rmem_max` = 4 MiB. So setting it can only lower the receive ceiling here.
- **Plan change (decided without the doc).** interfaces §2.1 "Sockets": do not set `SO_RCVBUF`;
  set `SO_SNDBUF` not at all (the send side autotunes to `tcp_wmem` max 4 MiB, the same as the
  `wmem_max` cap). Striping (k connections) carries the window. `fg node --check` still prints
  the values. This removes the only reason the doc was needed.

### N4. TCP keepalive and the slow-start restart

- reqwest sets `SO_KEEPALIVE` with a 15 s idle time on store connections (N1). unverified (kernel
  source not on host): whether a keepalive probe counts as "sent data" for
  `tcp_slow_start_after_idle`. The design does not rely on it either way: X6's restart is
  counted for every store request after an idle past the RTO.
