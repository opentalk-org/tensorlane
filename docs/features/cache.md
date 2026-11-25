# Retention, `p.gc` and `fg gc`

How `crates/store/src/cache/gc.rs` applies retention ([design.md](../design.md) sections 4 and
8). The coordinator and test mode run it on every open project once an hour
(`GC_INTERVAL`), with the window `FG_RETENTION` sets in their environment. `fg gc` runs it
now against the project named by `FG_PROJECT`: on its local store (`FG_STORE`), or, with
`FG_CLUSTER`, on the coordinator, which uses the `FG_RETENTION` of `fg gc`'s environment.
`p.gc(target)` is the same in code: the coordinator's `gc` call on a cluster, the in-process
host in test mode, with the `FG_RETENTION` of the client's environment; it returns the
report `fg gc` prints.

**Which jobs are kept.** The retention window is `FG_RETENTION`: `0`, a number of seconds,
or `30s`, `15m`, `2h`, `7d`. The default is `7d`. A job is kept if any of these holds:
- it is queued or running
- it is pinned (`job.pin()`)
- it finished within the window

**Per table** (project tables and op caches):
1. The data of removed recipes (`del t["c"]`) is dropped: the column and its `__fg_key_c`
   and `__fg_recipe_c`.
2. The Lance tags of jobs that are not kept are deleted, except tags on the latest version;
   a later run deletes those once their version is no longer the latest.
   Internal tags (which literal rows were synced) move to the latest version.
3. The dataset is compacted through `Tables::compact`, rewriting every fragment with a
   deleted row; a commit that conflicts makes it plan again. Job tags move from the
   compacted version to the compaction's version only when the versions between them only
   reserved fragment ids, so a job's commit in between leaves them where they are. Every
   version older than the window is removed unless a tag holds it. The latest version
   always stays.

**Cache entries and blobs.**
- An op cache entry is erased when it is older than the window and no kept version of any
  table holds its key. The anti-join that finds such entries sorts and spills to disk past
  256 MB. Op caches go after every project table, and each is pruned before its own
  compaction, so the erased entries leave the store in the same run; its key index is then
  built again from the entries left.
- A blob is erased when it was written before the window and before every queued or
  running job was submitted, and nothing refers to it. "Refers" means a version GC leaves
  (the latest, one inside the window, a tagged one) holds its hash, a call's `.result`
  value does, or a job's `fg.jobs.bundle` names it. A job rebuilt from commit logs has no
  bundle. Versions share fragments: each fragment's
  blob columns are read once per set of data files and deletions, whatever the number of
  versions holding it.

**Beside running jobs.** When the coordinator plans a job, it brings each op cache's key
index up to date and tags the cache's latest version with the job id
(`fg_store::cache::snapshot`); the job's probes read that version (`OpCache::open`). The job's
tags on its inputs and caches keep those versions while it is kept, so an entry it hits
that holds its value (a cell of an unnamed column) keeps the blobs it names until the job
is collected, even after GC erased the entry from the latest version. While the job is
queued or running, a compaction leaves its tags where they are: the version it holds open
keeps its files. What this does not cover is listed in [design.md](../design.md) section
8, "Beside running jobs".

**Records.** Each collected job is recorded in the catalog. Its history goes with its
versions (`crates/store/src/cache/history.rs`): its rows in `fg.jobs`, `fg.calls`, `fg.logs`,
`fg.errors` and `fg.edges`, its graph, code, leases, codes and identities, and the op and
recipe versions only it recorded that are not current. A collected job keeps its history
while a current definition comes from its graph (`Definitions::jobs`), a tag of a version
GC left names it or one of its calls, or a kept job's call continues from one of its calls.
Its code bundle then goes with the blobs nothing names. Reading one of its removed versions
raises `VersionGone`, naming the job: in `p.sql`, and when a view names that version at
`p.run`. `p.drop(job)` (`drop_job`) removes one ended job's history at once, with the
same check, except that only tags on a table's latest version count; it deletes the job's
tags, so retention frees its versions. `fg gc TARGET` and `p.gc(TARGET)` (`targets`) run retention with no
window on the target's datasets, keeping tags of pinned and running jobs.
