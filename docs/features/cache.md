# Retention and `fg gc`

How `features/cache/src/gc.rs` applies retention ([design.md](../design.md) sections 4 and
8). `fg gc` runs it against the project named by `FG_PROJECT` (store `FG_STORE`).

**Which jobs are kept.** The retention window is `FG_RETENTION`: `0`, a number of seconds,
or `30s`, `15m`, `2h`, `7d`. The default is `7d`. A job is kept if any of these holds:
- it is queued or running
- it is pinned (`job.pin()`)
- it finished within the window

**Per table** (project tables and op caches):
1. The data of removed recipes (`del t["c"]`) is dropped: the column and its `__fg_key_c`
   and `__fg_recipe_c`.
2. The Lance tags of jobs that are not kept are deleted, except tags on the latest version.
   Internal tags (which literal rows were synced) move to the latest version.
3. The dataset is compacted. Every version older than the window is removed unless a tag
   holds it. The latest version always stays.

**Cache entries and blobs.**
- An op cache entry is erased when it is older than the window and no kept version of any
  table holds its key. The anti-join that finds such entries sorts and spills to disk past
  256 MB. Op caches go after every project table, and each is pruned before its own
  compaction, so the erased entries leave the store in the same run; its key index is then
  built again from the entries left.
- A blob is erased when it is older than the window and nothing refers to it. "Refers"
  means a kept version holds its hash, a call's `.result` value does, or a job's
  `fg.jobs.bundle` names it. A job rebuilt from commit logs has no bundle.

**Records.** Job, call, error and log records are never removed. Each collected job is
recorded in the catalog. Reading one of its removed versions raises `VersionGone`, naming
the job: in `p.sql`, and when a view names that version at `p.run`.
