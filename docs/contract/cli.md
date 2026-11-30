# Command-line interface

This reference distinguishes available commands from the required control surface. Required commands and flags below are not advertised as executable until implementation and API validation land together.

## Available commands and arguments

| Command | Arguments and flags |
| --- | --- |
| `fg server` | `--store URL` |
| `fg node` | `--connect ADDRESS`, `--runtime MODE`, `--policy FILE`, `--memory SIZE_OR_PERCENT`, `--check` |
| `fg worker start` | `NAME --connect ADDRESS` |
| `fg worker stop` | `NAME` |
| `fg project rm` | `PROJECT` |
| `fg secret set` | `NAME`; reads secret value from stdin |
| `fg secret rm` | `NAME` |
| `fg sql` | `QUERY` as one positional argument |
| `fg gc` | Optional `TARGET` |
| `fg graph` | Optional `JOB`, `--store`, `--cluster`, `--project`, `--rows N` (default 2) |
| `fg wait` | `JOB`, `--store`, `--cluster`, `--project`, `--timeout SECONDS` |
| `fg token create` | `--org`, `--node`, `--owner`, `--hosts`, `--policy` |
| `fg token revoke` | `ID` |
| `fg share` | `TABLE --to ORG_OR_PUBLIC`, optional `--revoke` |
| `fg store set` | `TARGET`, `--org`, `--role`, `--endpoint`, `--region`, `--access-key`, `--secret-key-stdin`, `--allow-http`, `--default` |
| `fg store ls` | Optional `--org` |
| `fg store unset` | `TARGET`, optional `--org` |
| `fg update` | `VERSION` (including `latest`) |

Help/version parsing is available and rejects unknown commands/options. `--store` and `--cluster` conflict on graph/wait. There is no `fg ui` command.

## Required control surface

Every read command supports `--json`. Command spellings in this table are requested interfaces; where argument details are unspecified, the implementation must settle them with the API rather than silently guessing.

| Command | Required behavior |
| --- | --- |
| `fg status [job]` | Snapshot of progress, known totals, succeeded/failed split, rolling 5/15-minute rates, measured ETA, active nodes, health, and error groups. |
| `fg top [job]` | Refresh every 2 seconds: fetching/executing/uploading/committing/idle workers; ingest queue depth and p50/p95/max wait; RX/TX GB/hr; commit rate/p95/age; coordinator CPU/RAM; effective CPU, throttling, RAM, disk, and cache usage. |
| `fg cancel <job>` | Broadcast cancellation to the server, nodes, and workers; stop affected queued and in-flight work without rolling back committed data. Python counterpart: `Project.cancel(job)`. |
| `fg retry <job> [--only-errors] [--workers N] [--filter "..."]` | Retry selected failed work, optionally with less concurrency for rate-limited services. |
| `fg errors [job] [--group-by exception\|dataset] [--limit N]` | Summarize recorded failures by exception or dataset. |
| `fg nodes`, `fg leases` | Node health, effective/host CPU, memory, disk, active leases, and generations. |
| `fg doctor` | Check R2 access, coordinator ownership, secret decryption, TLS, cgroup limits, disk headroom, stale commits, and orphaned caches. |
| `fg cache gc` | Reclaim orphaned node caches and temporary directories without touching active jobs. |
| `fg worker scale` | Adjust a live worker count without cancelling the job; drain excess processes and keep in-flight calls alive. |
| `fg node join <join-uri>` | Join using a token carrying server address, CA SPKI pin, auth, and optional encrypted secret-key bootstrap. |
| `fg cluster token` | Mint the compact join token. |
| `fg cluster add ssh://user@host:port` | Install missing fg/uv, maintain a reconnecting SSH tunnel, and join a stateless node. |
| `fg cluster rm <node>` | Drain and disconnect a node so its machine can be removed without copying catalog state. |

Server ownership/recovery requires `--force-takeover` with a warning and `--snapshot-interval` for snapshot scheduling. Optional `fg node --fuse-dir <path>` (or automatic use when available) enables the read-only blob mount; lack of FUSE must leave ordinary Path access usable.

An active table with no commit for over 60 seconds reports `STALL DETECTED`. Throughput includes shards/hr, clips/hr, and GB/hr when those units are known. Metrics come from coordinator/node observations, not guessed totals or repeated full scans. Diagnostic targets and load checks are in [benchmarks](../benchmarks.md).

## Location and credentials

Project selection uses a command's `--project` when available, else `FG_PROJECT`; absence is an error. Local store selection uses `--store` when available, else `FG_STORE`, else `~/.fieldgraph/<project>`. Cluster requests use `FG_CLUSTER` and the cluster credential/CA path. Explicit graph/wait location flags select their backend. These CLI environment defaults are not automatically the defaults of Python `fg.project`.

Node `--check` performs dependency inspection and exits without starting a node. Runtime mode is process, Docker, or k3s as validated by the node startup path. Memory accepts sizes or percentages. Worker start connects to a node data endpoint (TCP or Unix); it does not start a coordinator. Worker stop operates across the selected cluster and refuses to stop processes held by a job.

## Read output and exit status

`fg sql` accepts `FG_SQL_FORMAT=table|csv|json`, default `table`. JSON is line-delimited rows. The current CLI collects query batches before formatting; it is not a bounded-memory streaming export interface. Invalid format values fail.

`fg graph` emits graph JSON for current definitions or one job, including preview rows and recorded/live counters. It does not run graph nodes. `fg wait` prints a JSON object with `job`, `status`, and `error`:

| Outcome | Exit code |
| --- | --- |
| Succeeded | 0 |
| Failed or cancelled | 1 |
| Still queued/running at timeout | 2 |
| Partial | 3 |

`fg node --check` exits 1 if dependencies are missing, otherwise succeeds. Other commands use their normal success/error return path; this contract does not assign additional stable numeric codes to every parser, network, or storage failure.

## Mutating commands

`fg gc` uses the same collection semantics as `Project.gc`, but prints a human summary and removed-column notices rather than the Python report dictionary. `fg project rm` removes project data/history/secrets and refuses queued/running jobs. Secret set reads stdin so the value need not appear in process arguments.

Token creation/revocation uses the server state directory. Grant choices distinguish organization clients, node operators (optionally organization-scoped), and owner clients. Host/policy arguments constrain node credentials; invalid combinations fail in the handler. Revocation prevents subsequent authenticated connection acceptance; it is not described here as rollback of work already committed.

Sharing grants/revokes read access to a qualified project table for an organization or `public`. Store registration accepts either an organization role or a URI prefix and credentials/options. A secret key is read from stdin in the relevant credential path. `store ls` prints JSON entries without secret keys. `store unset` removes registration; bucket data remains.

`fg update` requests a cluster version change with owner authorization. The coordinator installs/restarts; nodes update after held work drains. The command prints version/coordinator JSON.

