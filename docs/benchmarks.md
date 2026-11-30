# Validation and benchmarks

This document specifies acceptance checks for the [design](design.md). It records requirements, not passing results. Unit and integration tests accompany each runtime change; bug tests fail without the fix. Build, pytest, formatting, and clippy checks remain part of delivery. The load benchmark is optional, reusable, and shares fixtures and reporting with the existing benchmark suite rather than becoming a second unrelated harness.

## Workloads and baselines

Compare Fieldgraph with a plain script doing the same useful work: same inputs, transforms, concurrency, cache state, output bytes, storage backend, and durability requirements. Do not compare a persisted pipeline against a script that discards its results. Report framework overhead separately from useful computation and object I/O.

Vary op complexity, graph depth and fan-out/fan-in, node/coordinator/storage latency, object size/count, worker count, cache state, and network bandwidth. Include CPU, I/O, GPU where available, SQL, streaming, expansion, mixed and complex graphs, retries, and recovery.

Include an archive/download pipeline resembling production ingestion: 146 datasets, 32M+ audio blobs, 96 workers, and approximately 500 GB/hour of uploads provide the reference scale, not a claimed benchmark result. A scaled local fixture must retain the workload's small-object distribution, large archives, expansion, decoding, and upload contention. Include a 40 GB archive expansion and partial reads of a roughly 58 MB audio file when running the full load suite.

Each result reports an expected target derived from measured CPU, GPU, disk and network limits, object request latency, and a stated margin. Report throughput, end-to-end and tail latency, first-output delay, peak memory/temp disk, transferred bytes and request counts, and commit p50/p95/p99. Preserve the inputs, configuration, hardware limits, and results so runs are repeatable. A numeric target without its assumptions is not a pass criterion.

## File access

| Check | Required outcome |
| --- | --- |
| Seek inside a 10 MB blob | Fetch less than 512 KB from the mock object store; assert bytes, not just requests. |
| Blob under 256 KB | One range request, served in memory without a temporary file. |
| Repeated cached slice | No repeated remote fetch; measure the sub-millisecond cache-hit target. |
| `str`, `os.fspath`, `read_bytes` | Materialize only when needed, once; preserve normal Python return types. |
| Return an untouched blob | Same BLAKE3 hash, no download, rehash, or extra PUT. |
| `stat().st_size` | Known size without downloading. |
| Library integration | Partial PyAV/Ogg-Opus or ZIP read, plus file-object compatibility with soundfile, tarfile, PIL, PyArrow, and h5py. |
| No FUSE privileges | Normal Path operations work in an unprivileged container. |
| FUSE available | Filename-based ffmpeg seeks and mmap use the range/cache path. |

## Ownership and recovery

A second coordinator cannot acquire a live store. Test expired leases, heartbeat failure, forced takeover, stale writers, interrupted snapshot uploads, conditional head updates, clean release, and crash recovery on a fresh host. Recovered catalogs pass `PRAGMA quick_check`; access and job metadata remain usable.

Snapshotting and diagnostics add no serial network request to commits and hold no SQLite write lock during uploads. Compare sustained ingest with them enabled/disabled: no throughput regression or stalls, and under 5% impact on commit p50/p99. Report measurement uncertainty rather than claiming mathematically zero overhead.

## Workers, scheduling, and cleanup

Mock cgroup v1/v2 quotas and ancestor limits, including fractional CPU limits such as 61.4 CPUs on a 128-thread host. Start nodes without writable cgroups; exceed a worker's process-tree memory and observe `OutOfMemory`, split/retry, and successful sibling preservation. Test explicit worker overrides against profiles, node-local memory sharing, and submission fit checks.

Exercise RSS/disk thresholds at 80%, ingest queue backpressure, GPU availability, and automatic sizing caps. Scale 32→52 and 56→32 during a job, including a disk-pressure scenario at 85%; no in-flight work is killed solely by scale-down. Only jobs placed on a node retain its idle processes.

Kill or cancel during computation, expansion, and upload. A terminal job or `no lease` must not leave workers processing stale batches. Call temporary directories are reclaimed without worker cleanup; active files and caches remain protected. Missing secrets fail before launch, targeting less than one second, and removed working directories cannot cause a delayed environment-install failure.

## Cache and streaming

Submit identical code and the same worker lockfile from clients with different unrelated packages: keys and hits agree. Change only profiles/placement: keys stay unchanged. Change relevant worker dependencies: keys change.

For 1→N, verify keep reuses every child of completed parents and computes new parents. Sliced refresh changes only selected parents, removing obsolete children. Test async concurrency consistently across per-row shapes. Interrupt near the end of a large parent: bounded chunks and durable progress prevent full-buffer disk growth and preserve completed work. Restart produces the same children and order without treating partial parents as complete.

The remaining read, graph, binding, and Result consistency cases are in [API consistency](api-consistency.md).

## Observation

Known upstream totals appear before all input is prefetched; unknown live totals stay unknown. Verify succeeded/failed separation, rolling 5/15-minute rates, measured ETA, error grouping, worker states, upload waits, network and resource metrics, and the 60-second stall warning. Test the two-second display and JSON output against captured metrics. Operators should identify the cause of an incident from these views within two seconds of viewing them, without manual host inspection.
