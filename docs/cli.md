# Tensorlane CLI Specification (`tl`)

Complete command-line interface for the single static `tl` binary (**26 consolidated commands**).

## 1. Global Flags & Environment

| Flag / Env Var | Meaning | Precedence |
| --- | --- | --- |
| `--store <path\|remote:proj>` / `TL_STORE` | Target store (`./.tensorlane` default) | CLI > env > `tl.local.toml` > `~/.config/tl/config.toml` > `./.tensorlane` |
| `--branch <name>` / `TL_BRANCH` | Branch ref (`[project].branch`, default `main`) | CLI > env > `tl.toml` |
| `--json` | Machine-readable JSON output (all read commands) | CLI flag |
| `--locked` | Fail if lockfiles or pinned `@deps` need updates | CLI flag |

- **Local vs. Server:** `--store ./.tensorlane` (or any local path) runs `coord` + `node` locally inside `tl` via an idle-timeout detached host (zero `tl server`). `--store <remote>:<project>` (or `https://...`) connects over HTTPS/TLS to a `tl server` configured via `tl auth login` (clients never configure raw `s3://` `--store` URLs or hold bucket delete keys).
- **Store commands.** The CLI, SDK and Workbench submit each logical operation through the [same coordinator API](architecture.md#2-server-and-coordinator). Changing `--store` selects the endpoint and access policy. Both endpoints call the store owner directly. A `run` needs no preliminary `plan` command. Git sync, direct transfers and push authorization keep their own protocol steps. Local `fmt`, `check` and `lsp` use repository and compiler services independently of the store owner.
- **Live output.** A foreground run, `wait` or `status -w` receives a snapshot and subscribes to changes for the same run. Reconnect resumes that run even if a newer one started. The 2s watch interval controls display refresh. Watchers issue no periodic store reads. See the [request contract](performance.md).

---

## 2. Command Reference (26 Commands)

### A. Repo & Language (`cargo`-style, pure & fast)
| Command | Usage | Behavior |
| --- | --- | --- |
| `tl init` | `tl init [dir]` | Creates `tl.toml`, a starter `.tlane` file (`pipeline.tlane`), and `.gitignore` (`.tensorlane/`, `tl.local.toml`). |
| `tl check` | `tl check [--codegen] [--update-lock]` | Full-repo compilation of all `.tlane` files (`N` graphs) + `.py`/`.rs` repo-boundary checks, SQL (`sqlparser` + project-bound `lang::SqlLogicalValidator`), generated-type sync & strict typed op checks (zero `dict`/`Any`), same-file collisions, cycles, & domain checks (`<1s` offline). `--codegen` writes Python/Rust type files; `--update-lock` resolves Git pins, Cargo and uv manifests and PEP 723 scripts and refreshes `tl.lock`. |
| `tl fmt` | `tl fmt [--check] [<file>.tlane...]` | Formats all repo `.tlane` files (or specified paths) canonically (2-space indent, 110-col width, sorted imports). |
| `tl lsp` | `tl lsp` | Runs pure-Rust Language Server Protocol over stdio (`textDocument/semanticTokens/full` & `delta` incl. `temp` & SQL tokens, `hover`, diagnostics, goto-def, inlay hints). |

### B. Versioning & Store Sync (`git`-style)
| Command | Usage | Behavior |
| --- | --- | --- |
| `tl fetch` | `tl fetch <remote:proj> [branch]` | Downloads only branch ref + commit JSON (~16 KB, 0 data bytes) plus Git tracking refs from `tl server` into `./.tensorlane/refs/remotes/<remote_hash>/<branch>.json` and records lazy presigned range-GET origin links (streamed via NVMe LRU). |
| `tl pull` | `tl pull <remote:proj> [branch] [--slice "<SQL>"]` | Honors `--store`/`TL_STORE`; downloads Parquet/blob data from `tl server` (via presigned GETs) locally for offline work (`--slice` writes a new local input commit so sliced data never collides). |
| `tl push` | `tl push [branch] --to <remote:proj> [--branch <dst>]` | Uploads missing chunks/blobs via 3-step `PlanPush` (`pending_uploads` -> direct presigned S3 PUT -> `CommitPush`, copying reachable `origin_store` objects server-side or uploading locally pulled chunks cleanly) and fast-forwards Git objects on `tl server` (`git push` keeps GitHub in sync). Refuses dirty local trees, `[deps.override]`, or dirty promoted-tip provenance (`dirty_worktree == true` / `deps_overridden`) on protected refs (`<remote:proj>` identifies 1:1 with the Git/GitHub repo). |
| `tl branch` | `tl branch [-d <name>]` | Lists branch heads (`refs/heads/*`) or deletes an unprotected data branch ref (never deletes Git commits or shared `data/`/`blobs/`). |
| `tl reset` | `tl reset <ref\|commit> [--branch <name>]` | Atomically moves `refs/heads/<branch>` back to an earlier un-evicted commit via `coord` CAS (`VersionGone` if already GC'd; leaves abandoned commits for `tl gc`; restore run files via `git restore --source refs/tl/runs/<run_id> .`). |
| `tl log` | `tl log [--branch <name>] [-n <N>]` | Shows commit history (`commit_id`, `git_sha`, `run_message`, targets, status, keeps, stats). |
| `tl diff` | `tl diff <a..b>` | Compares code diffs, O(changed chunks) manifest diffs, and cross-ref SQL row/metric diffs. |
| `tl pin` | `tl pin <path\|commit> [--ref <branch\|commit>] \| ls \| rm <path\|id>` | Protects `<file>.tlane:<var>`, `<remote:proj>:<file>.tlane:<var>`, `<target>.<col>`, or `<commit>` cleanly via path + content-hash pins (`pin == repo + .tlane path + var`, `SourceMap`-resolved on write, rename-safe in GC). |
| `tl gc` | `tl gc [--dry-run] [--drop <target>] [--config get\|set ...]` | Executed by the store's owning `coord` (`host.lock` locally, `tl server` remotely): walks protected roots (`refs/heads/*`, `refs/tags/*`, `refs/pins/*`) + `keep_history`/TTLs + active runs/`pending_uploads`/`skipped_units` + commit `blob_refs`, prints `(action, item, size, recompute_$, break_even, reason)` on `--dry-run`, writes fail-closed `gc/tombstones/<epoch>.json` before reclaiming lowest `break_even_days` objects after `>=1h` orphan grace window (reaping only orphaned `refs/tl/runs/*`), and manages `<store>/store.json` policy via `--config`. |

### C. Planning, Execution & Query
| Command | Usage | Behavior |
| --- | --- | --- |
| `tl plan` | `tl plan (<file>.tlane[:target] \| <file>.tlane <targets...> \| <preset>) [--from <ref>] [--cache "<stmts>"]` | Requests a plan from the coordinator. After full-repository compilation (`N` graphs), the coordinator runs the pure two-step planner (0 internal `data/` GETs) on the explicit target closure only (`<file>.tlane` runs terminal tables in that file; `<target>` resolves `<var>`, `<table>.<col>`, `<table>[Port]`, or `<alias>.<table>` scoped to `<file>.tlane`; no hardcoded `pipeline.tlane` default and zero global table names); evaluates `--cache` (`KEEP`/`UNKEEP` op paths/globs, `REFRESH`/`UNREFRESH` `<file>.tlane:<var>` + optional `WHERE <sql>` inside the target closure); reports `Cached`/`New`/`Partial`/`Stale`, `WorkVolume::{Exact, Dynamic}`, stale reasons, cross-cloud egress warnings, time/`$` cost, and target-closure `plan_hash`. |
| `tl run` | `tl run (<file>.tlane[:target] \| <file>.tlane <targets...> \| <preset>) [-m <msg>] [--from <ref>] [--plan <hash>] [--cache "<stmts>"] [--follow] [--detach]` | Submits the run to the coordinator. After full-repository compilation (`N` graphs), the coordinator dispatches only the selected target closure’s `ExecutionPlan.stages` (`PlanStale` if `--plan` drifted); always requires explicit `<file>.tlane[:target]`, `<file>.tlane <targets...>`, `<file>.tlane`, or `[run.<preset>]` (zero global table names); applies `--cache` (`KEEP`/`UNKEEP` op paths/globs, `REFRESH`/`UNREFRESH` `<file>.tlane:<var>` + optional `WHERE <sql>`); creates 1 new unique Git commit under `refs/tl/runs/<run_id>` (even on clean trees or unborn `HEAD`; `dirty_worktree = false/true`, pushed cleanly to `tl server` on remote runs); `--from <ref>` seeds a branch; advances branch ref on success (carrying forward unaffected sibling graphs) or `refs/failed/<run_id>` on partial/failure/head-drift. |
| `tl retry` | `tl retry [run_id] [--only-errors] [--workers <N>] [--filter "<SQL>"]` | Resumes salvaged chunks & partial `1->N` prefixes from `refs/failed/<run_id>` (defaults to latest failed/partial run on target `--branch`) and advances target branch on success. With both flags, only failed rows matching `--filter` are retried. |
| `tl cancel` | `tl cancel <run_id>` | Sends one cancellation to the coordinator, which stops affected node work, workers and in-flight S3 multipart uploads (`<2s` stop). |
| `tl wait` | `tl wait [run_id] [--timeout <dur>]` | Waits for the terminal event or timeout. Exits with `0` for success, `1` for failure or cancellation, `2` for timeout and `3` for partial success. |
| `tl status` | `tl status [run_id] [-w\|--watch] [--errors] [--group-by <col>] [--workers]` | Shows job progress (known vs prefetched rows separately), worker states, queues, error groups, 5/15m throughput, ETA, upload queue, RAM/disk/cache, and `STALL DETECTED` (>60s without commit). `-w` refreshes every `2s`. |
| `tl sql` | `tl sql "<SELECT\|EXPLAIN>" [--format table\|csv\|ndjson]` | Streams DataFusion SQL over path-addressed tables resolved from the commit's `keep_map`-rekeyed full-repo `SourceMap` (strictly double-quoted `"<file>.tlane:<var>"`, `"<branch>"."<file>.tlane:<var>"`, or `"<remote:proj/branch>"."<file>.tlane:<var>"` — zero global names; committed, fetched, time-travel) + all 13 read-only system tables (`jobs`, `refs`, `pins`, `ops`, `calls`, `errors`, `logs`, `tables`, `edges`, `nodes`, `workers`, `versions`, `projects`). |
| `tl ui` | `tl ui [--host <ip>] [--port <N>]` | Serves the unified embedded millions-row Web UI locally (`tl server` embeds the exact same UI). |

### D. Ops, Security & Daemons
| Command | Usage | Behavior |
| --- | --- | --- |
| `tl doctor` | `tl doctor` | Verifies local `host.lock` or `tl server` auth & scoped bucket access, `store.json`, secret decryption, TLS, cgroup limits, disk headroom, stale commits, and orphaned caches. |
| `tl secret` | `tl secret set <NAME> \| ls \| rm <NAME>` | Reads encrypted secret value for `secret("NAME")` from stdin (never echoed/stored plaintext; `~/.config/tl/secrets.enc`/keyring locally, `control/` on `tl server`). |
| `tl auth` | `tl auth login <url> [--name <alias>] \| logout \| token create --role client\|node\|owner \| share [--to org\|public] [--revoke]` | Authenticates CLI against a `tl server`, mints org-scoped user or node join tokens (`URL` + `CA SPKI` pin + optional secret bootstrap), and manages cross-org table sharing. |
| `tl server` | `tl server [--listen <addr:port>] [--config <server.toml>]` | Starts control-plane server hosting each project's Git bare repo (peer remote alongside GitHub) + cloud bucket credentials, `[worker.*]` pools, single owning `coord` per store, store registry, `control/` encrypted state, scoped token/presigned URL minting, HTTP API, Web UI. |
| `tl node` | `tl node [--server <url>] [--join-token-file <path\|->] \| --scale <ops=N> \| --drain` | Starts stateless GPU/CPU worker pool (`--server` optional when join token embeds URL; token read from file/stdin to avoid `/proc/cmdline` leaks; `uv` + `cache/builds/`), or live-scales/drains workers without killing in-flight calls. |

---

## 3. End-to-End Terminal Walkthrough

```bash
# 1. Start a brand-new project offline (`./.tensorlane`)
git init my_tts && cd my_tts && tl init && git add -A && git commit -m "init"
tl check --codegen && tl check                               # parses all .tlane + .py imports across repo
tl plan pipeline.tlane:curated_clips && tl run pipeline.tlane:curated_clips -m "initial local pass"
tl sql "SELECT speaker, count(*) FROM \"pipeline.tlane:curated_clips\" GROUP BY speaker"

# 2. Or clone an existing team repo (GitHub or `tl server`), fetch prod metadata (~16 KB), & iterate dirty
git clone https://github.com/opentalk-org/audio_tts && cd audio_tts
tl auth login https://pipe.team.internal:7750 --name cluster
tl fetch cluster:audio_tts main
tl run pipeline.tlane:sft_metrics --branch exp/new-vad --from main -m "test lower VAD threshold"
tl status -w                                                 # live 2s dashboard in terminal 2
tl run pipeline.tlane:sft_metrics --branch exp/new-vad --cache "KEEP ops/train.py:decode_pcm; REFRESH pipeline.tlane:audio_clips WHERE snr_db < 5"
tl status --errors && tl retry --only-errors

# 3. Commit clean code, verify 100% cache hit on clean `main`, sync GitHub + `tl server`, & promote
git add -A && git commit -m "Tune VAD and fix decode edge cases"
tl run pipeline.tlane:sft_metrics --branch main --from exp/new-vad -m "clean release snapshot"
git push origin main && git push cluster main                # both GitHub (`origin`) & `tl server` (`cluster`)
tl push main --to cluster:audio_tts --branch main

# 4. Run directly on the team's multi-GPU cluster (`tl server` syncs `git_sha` -> GPU fleet; 0 S3 keys on laptop)
echo "$OPENAI_API_KEY" | tl secret set OPENAI_API_KEY --store cluster:audio_tts
tl plan pipeline.tlane:all_metrics --store cluster:audio_tts --branch main
tl run  pipeline.tlane:all_metrics --store cluster:audio_tts --branch main --plan 8f3a... -m "nightly full train"
tl wait --store cluster:audio_tts                          # exits 0/1/2/3 in CI

# 5. Pin by repo + file path + variable & break-even GC on the remote store
tl pin pipeline.tlane:all_metrics --store cluster:audio_tts
tl gc --store cluster:audio_tts --dry-run
```
