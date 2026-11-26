# Coverage of the interface plan (2026-11-25)

This file checks whether `plan/interfaces.md` implements every case of `usecases-api.md` (UA), `usecases-streaming.md` (US), `usecases-storage.md` (UD), `usecases-cluster.md` (UC), `latency-jobs.md` (LJ) and `latency-throughput.md` (LT). It also checks every feature line of `notes-digest.md` §5, every open bug of §4 and every invariant of §1, against the risk findings (`risks-lance.md`, `risks-fieldgraph.md`, `risks-network.md`) and the owner decisions in `plan/README.md`.

Nothing was run to write it. Interface names are those of `interfaces.md`, and "if." means `interfaces.md`. A status is:

- **covered**: the named items do what the case expects, at its counts.
- **partly**: something is missing, as stated.
- **missing**: no interface item does it.

Contents:

1. Case table: UA, US, UD, UC, LJ, LT, notes-digest §5, §4 and §1
2. Gaps, grouped by interface file
3. Conflicts
4. Interface items no case uses

---

## 1. Case table

Note: the statuses, interface items and "Missing" cells below were re-taken against interfaces.md as of 2026-11-25, after reviews 9-10 (changes listed in the last section of this file).

### 1.1 `usecases-api.md` (UA001–UA091)

Totals: 87 covered, 4 partly (UA044, UA050, UA054, UA091), 0 missing. Checked against the current interfaces.md (body lines 1-3060). A definition check that lives only in a Python module the plan keeps (`py/graph/ops.py`, `project.py`, `cache/keys.py`) counts as covered; a check no module names counts as partly.

| ID | Title | Interface items | Status | Missing |
|---|---|---|---|---|
| UA001 | 1→1 first run | `ProjectHost::plan`, `Planned`, `Lease`/`LeaseSpec.inputs`/`.caches`, `Tables::open`, `OpCache::probe`, `Pipe<WorkerBatch>`, `RowOp`, `run_stage`, `NodePublisher`, `Part.inline`, `PartKind::Append`/`OpFiles` (one `Update` per table per cycle, `CommitBatch` §2.3, §5.3 step 2), `Publisher::submit`, `Committer::commit`, `HeadsHandler`, `OpCache::entries`, §5.5 step 4 output tags, `CatalogTx::define_recipe`/`record_op`/`record_calls` | covered (unverified: the 1.0 ms (T1) and 100 ms (T2) paths hold only if the unmeasured CPU budgets hold, if. §9.5 :2947, R5-N7, and at B only with moto ≤ 5 ms per step, :2910) | – (boot gates pass, if. §9.5 :2916-2917) |
| UA002 | rerun, nothing new | `Coverage::uncovered`, `Planned.work = None`, `CallPlan` hits, `Tables::tag_put`, §5.5 step 5 (`Maintenance::Records` on `calls_recent`), `CatalogTx` | covered (unverified: the 0.4 ms (T1) and 40 ms (T2) paths rest on the CPU budgets, if. §9.5 :2947, and on moto ≤ 5 ms per step, :2910) | – (the hit row rides one property-only `Maintenance::Records` commit, if. §8 Q16 :2812, §4.6 :2252; the case's "no Lance commit" is replaced by it for invariant 39; rerun gate passes, §9.5 :2918) |
| UA003 | after 1,000 appended rows | `Coverage::uncovered`, `Uncovered.fragments`, `LeaseSpec.fragments`, `StageEnd.waits` → `Progress` | covered | – |
| UA004 | 1→N, `_parent` | `ExpandOp`, `PartKind::Append`, `OpCache::entries`, `DeleteRows::Pos` in the same `PartKind::Update` part, `resolve_deletes`, `LeaseSpec.replace_children`/`.rerun` | covered | – (old children go in the version that takes the first new ones, invariant 13: if. §4.2 "1→N children" :2169-2172) |
| UA005 | `key=` | py `graph/ops.py` `op`; `ExpandOp`/`StreamOp` row ids, `Part.ids` | covered | – |
| UA006 | duplicate `_id` from yields | `NodePublisher::add` (dedup within a batch), `Part.ids`, §5.2 step 3 (id tail, `IdFilter`, `IdPages`), `DuplicateId` (`Error.ids`, `WireError.ids`) | covered | – (if. §5.2 step 3 :2348-2352, §4.2 "Ids and upserts" :2164; the error names the table and the first 10 ids, :2164; that the `fg.errors` row also names the op is not stated, unverified) |
| UA007 | N→M stream | `StreamOp`, `LiveLog`, `Read`/`Rows`, `cursor_column`, §5.2 step 6, §5.4, `DependsOn::Rows`, `resume_rule` (`Resume::Hit`), `CallPlan` hits, §5.5 step 5 | covered | – (rerun hit row: as UA002) |
| UA008 | N→1 Value | `StreamOp` (Value), `Publish.calls`, `CallRecord`, `DependsOn::Rows`, §5.4, `call_blob`, `Backend.sql` | covered | — |
| UA009 | 1→1 with stream parameter | `RowOp`, `LiveLog`, `Read`/`Rows`, `Identities::table`, `LeaseSpec.inputs` | covered | — |
| UA010 | 1→N with stream parameter | `ExpandOp`, `LiveLog`, `Read`/`Rows`, `LeaseSpec.inputs` | covered | — |
| UA011 | `stream=` by name | py `graph/ops.py` (`ParamSpec.stream`) | covered | — |
| UA012 | source | `StreamOp` (Source), `WorkerPool::start_source`, `result_call_key`, `checks::check`, `CacheHead` | covered | — |
| UA013 | never-ending source, `follow=True` | `JobPlan.follow`, `follow.rs`, `Trigger::Interval`, `Config.commit_interval`, `ControlPlane::progress`, `Cancel`, §5.7, `jobs.json`, §5.6 | covered | — |
| UA014 | class `init`, warm reuse | `Assign`, `processes.rs`, `NodeOptions.worker_idle`, `env.rs`, py `op_key` | covered | — |
| UA015 | `init` holds a Value | `ArgValue::Value` via `Ctx`, py `op_key`, `PlanError::LoopWaits`, `DependsOn::Call`, `LeaseSpec.values` | covered | – (`DependsOn::Call{call}` is met when the call's record commits, if.:674-675, §5.4 :2409) |
| UA016 | `async`, `concurrency=` | py `Worker`, py `graph/ops.py`, `Pipe<WorkerBatch>` `Count(n)`, n ≥ 2 per process (if.:506) | covered | — |
| UA017 | async generator | py `Worker`, `ExpandOp` | covered | — |
| UA018 | `fg.Batch` | `batching.rs`, `RowOp`, `Batch` | covered | — |
| UA019 | `Batch(cost="column")` | `batching.rs`, `RowError`, py `graph/ops.py`, `PlanError::CostColumn`, `checks::check` (`heads` schemas) | covered | – (if.:1442, :1454-1456) |
| UA020 | `Batch(cost=fn)` | costs in `RowsResponse` (if.:1696), `Batch` mode Costs, py `Worker.batch` | covered | — |
| UA021 | OOM split | `batching.rs`, `processes.rs`, `Retry` | covered | — |
| UA022 | `by=` | `CallPlan.by`, `StreamOp`, `derive`, `BY_BUCKETS`, `plan_placement`, `Push`, `Pipe<EdgePush>`, `remote_edge`, `Ack` | covered | — |
| UA023 | DDP `count=` | C `streaming.rs` (ranks), `group_op_key`, `deal`, `RankPlace`, `Push`, `Blobs::put_pack`, `DependsOn::BlobPack` | covered | — |
| UA024 | `retries=` | `run_stage` retries, `RowError`, `rows_outcome`, `JobOutcome::Partial`, py `Job.wait` | covered | — |
| UA025 | `timeout=` | py `Worker` timeout, `processes.rs`, `Pipe<WorkerBatch>` `Count(1)` with `timeout=` | covered | – (with `timeout=` the worker window is `Count(1)`, so a hang holds no other row: if.:2850, :506, §6.1 :2540) |
| UA026 | `resume=` continue | `last_resume`, `cursor_column`, `CallPlan.resume`, `resume_rule`, `DependsOn::Rows` | covered | — |
| UA027 | `resume=` after a failed attempt | `last_resume`, `NodePublisher::last_pending`, `NodePublisher::trigger`, `Committed`, `PublishAck`, `drop_after`, `DeleteRows::Pos` | covered | – (resume from the unacked buffer by `last_pending`, if.:1760-1762; withdrawals by `DeleteRows::Pos`, :1763-1769) |
| UA028 | rewind after an edit | `resume_rule` (Rewind), `changed_ids`, `drop_after` (`DeleteRows::Pos`, resolved at take, §5.3 step 2.3), `ProjectHost::edit`, `write_edit` | covered | – (edit leg: client → coordinator, 3 round trips, C 450 / D 190, pass: if. §9.2 :2856, §9.4 :2891) |
| UA029 | several passes | `LiveLog::read`/`wait_beyond` (spill past `STORED_WINDOW`) | covered | — |
| UA030 | `fg.op` option conflicts | py `graph/ops.py` | covered | — |
| UA031 | `resume=` definition errors | py `graph/ops.py` | covered | — |
| UA032 | `fg.Batch` argument errors | py `graph/ops.py` `Batch` | covered | — |
| UA033 | two ops, one name | py `graph/ops.py`, `PlanError::DuplicateOp`, `GraphIndex::new` | covered | — |
| UA034 | call-site errors | py `Op.__call__` | covered | — |
| UA035 | dynamic-code warning | py `cache/keys.py` `op_key` | covered | — |
| UA036 | `@fg.graph`, not fused | py `graph`, `NodeKind::Graph`, `GraphIndex::listed`, `describe`, `CatalogTx::record_op`, one `Update` per table per cycle (`CommitBatch`, §5.3 step 2) | covered | – (K-KINDS closed: every cycle of a table is one Lance transaction, if. §5.3 step 2.4 :2381, §9.1 :2848, §9.6 :2962) |
| UA037 | `@fg.graph` fused | `pool.rs` fused slots, `WorkerSpec`, py `Worker` | covered | – (as UA036) |
| UA038 | nested graphs | `GraphIndex::listed`, `plan_placement`, `Push`/`Pipe<EdgePush>`, `describe` | covered | – (as UA036) |
| UA039 | graph adds a column to its input | py `graph/ops.py` `graph` | covered | — |
| UA040 | secret from the environment | `ArgValue::Secret`, py `Worker` | covered | — |
| UA041 | stored secret | `secrets.rs`, `LeaseSpec.secrets` (`Sealed`), worker→node `secret` answered from the lease, `ProjectHost::set_secret`/`remove_secret`, `SecretRevoked` | covered | – (secrets ride the lease, no coordinator request: if.:807-809, :942, §3.3 :2047) |
| UA042 | literal rows | `Backend.sync_literal`, coordinator `sync_literal` (§3.3), `write_edit`, `ProjectHost::edit`, tag `literal-<hash24>` | covered (unverified: the 0.6 ms (T1) and 60 ms (T2) paths rest on the unmeasured CPU budgets, if. §9.5 :2947, and on moto ≤ 5 ms per step, :2910) | – (edits client → coordinator, append 2 store requests in 3 round trips, pass: if. §9.2 :2856-2858, §9.4 :2891) |
| UA043 | duplicate literal ids | py `project.py` | covered | — |
| UA044 | `p.table(None)` and edits | `Backend.declare`/`append`/`update`/`delete`, `ProjectHost::declare`/`edit`, `Edit`, `write_edit` (missing ids named), `PartKind::Update`, `DeleteRows::Ids` | partly | `declare` still replies `()` (if.:1518, §3.3 :2028), but the case's one request must return the existing name's kind (usecases-api:958-959); if. §9.1 :2834, :2842 say the "`declare` reply" is decided in §3.3, which does not show it. Closed: edit route passes O (§9.4 :2891); a missing id fails (`write_edit`, :1028-1029); an update is one `Update` version (:1032-1034) |
| UA045 | one op writer | `TableSource::Writers`, `WritersOp`, `sql/writers.rs`, `_source`, `RunRequest.index`/`docs`/`stores` | covered | – ("0 requests at definition" is not stated; `RunRequest` carries the table settings, if.:947) |
| UA046 | writers from two scripts | `TableSource::Writers`, catalog `sources`, `WritersOp`, `Publisher`, `partition_leases`, `DeleteRows::Source` | covered | – (a redefined writer's rows go by `DeleteRows::Source`, if.:1021; one transaction per cycle, §5.3 step 2.4) |
| UA047 | writer types do not unify | `type_conflict`, `tables/schema.rs`, `PlanError::WriterTypes`, `checks::check` (`heads`) | covered | – (if.:1445, :1454-1456) |
| UA048 | `store=` URI | `ProjectHost::open_store`, `Store::open`, catalog `locations`/`stores`, `probe_stores`, `plan_placement`, `PlanError::StoreUnseen`, `Tables::copy_to` | covered | – (if.:1446, :994) |
| UA049 | `index=` | `TableSpec`/`RunRequest.index` (`IndexSpec`), `declare`, `index_column`, `drop_index` (`Maintenance::DropIndex`), `IndexKind`, §5.5 step 8 | covered | – (`set_index` deleted, `index=` rides `declare` and `RunRequest`, if. §3.3 :2028, §6.2 :2554; a column left out loses its BTREE, §4.2 :2179) |
| UA050 | `doc=` | `TableSpec.doc`, `RunRequest.docs`, `system.rs` (`fg.tables`) | partly | no catalog column holds a table doc (if. §4.7 `tables` :2262 has project, name, kind, created); "`doc=None` keeps the earlier doc" is not stated |
| UA051 | `disk_cache=` | `TableSpec.disk_cache`, catalog `disk_cached`, `BlockCache`, `LeaseSpec.inputs` | covered | – (the coordinator keeps the setting in catalog `disk_cached`, if.:2281, so the `declare` reply `()` does not matter here) |
| UA052 | row-local view | `classify` (`ViewShape::RowLocal`), `ViewOp`, `changed_ids` | covered | — |
| UA053 | set-based view | `ViewShape::SetBased`, `SqlEngine::sql_over`, `LiveLog`, `DependsOn::Rows`, `by_ids`, `ViewOp` (`check_unique`) | covered | – (a repeated view `_id` is refused naming it, if. §9.7 :3026) |
| UA054 | `params=` switch back | `ProjectHost::define_view`, catalog `views`, `Tables::versions`, tags, `Maintenance::Restore` | partly | `Maintenance::Restore(u64)` exists (if.:1142, labelled UD044), but no planning rule makes a params switch-back a hit that commits the earlier version as the new head (no if. line ties `Restore` to views) |
| UA055 | `store=False` view | `ProjectHost::define_view`, `SqlEngine::sql`, `ViewOp` | covered | — |
| UA056 | `_parent` join of live inputs | `ViewOp` (`_parent` index), `LiveLog` | covered | — |
| UA057 | outer join on `_parent` | `classify` (`monotone: false`), `ViewOp`, `RowKind::ParentEnded` | covered | – (settled after this pass: a plain LEFT JOIN on `_parent` streams with `RowKind::ParentEnded` when the children are the same job's 1→N output of the parent table, the case's shape; the GROUP BY form and other children sources are set-based, C + L; if. §2.4 `classify`, §9.7 C3) |
| UA058 | view errors | py `project.py`, `classify`, `PlanError::ViewColumn`/`ViewSql`, `checks::check` (`heads`) | covered | – (if.:1443-1444, :1454-1456, §9.7 :3027) |
| UA059 | `env=` uv project | `env.rs`, `processes.rs`, py `env_packages`/`lock_versions`, `workers/bundle.py` | covered | — |
| UA060 | `env="docker://…"` | `image.rs`, `launch.rs` `Mode` | covered | — |
| UA061 | `cpu=`, `memory=` | `launch.rs`, `budget.rs`, `processes.rs`, catalog `workers`, `plan_placement`, `PlanError::WorkerTooBig`, `checks::check` (`limits`) | covered | – (if.:1447, :1454-1456) |
| UA062 | `gpu=` | `processes.rs`, `launch.rs`, `pool.rs` | covered | — |
| UA063 | `count=`, `hosts=` | `plan_placement`, `deal`, `Planned.work`, `Uncovered.stages` | covered | — |
| UA064 | `p.worker(ops=)` names | py `project.py` | covered | — |
| UA065 | table target with stored recipes | `ProjectHost::stored_recipes` (`StoredRecipe`), `Backend.stored_recipes`, §3.3 `stored_recipes`, `call_blob`, py `project.py` | covered | – (one request returns column, recipe, graph node, call-site hash, job and rows: if.:1542-1543, :1566, :2031; K-RECIPE) |
| UA066 | column and Value targets | `GraphIndex::listed`, catalog `jobs` (inputs) | covered | — |
| UA067 | `follow=True` over editable table | `JobPlan.follow`, `follow.rs`, `ProjectHost::edit`, `Committed`, `Kind::Settled`, `changed_ids`, `ViewOp`, §5.7 (no `cancelling` status) | covered | – (edit leg K-EDIT C 450 / D 190, pass, if. §9.4 :2891; follow notice after the commit, LJ044 pass, :2885; a cancel reads `running`, :1354-1355, §5.7 :2490) |
| UA068 | `refresh=[op]` | `JobPlan.refresh`, `run_stage`, §4.3 cache Delete part (`DeleteRows::Keys`), `PlanError::RefreshNotRun`, C `plan.rs` | covered | – (if.:1020, §4.3 :2190, :1436; one transaction per cycle, §5.3 step 2.4) |
| UA069 | `refresh={op: slice}` | `JobPlan.slices`, `SliceSpec`, C `plan.rs`, `LeaseSpec.plan` (slice SQL by reference), `LeaseSpec.replace_children` | covered | – (the leased node evaluates the slice, K-COORDREAD: if. §6.2 :2561, :756-758) |
| UA070 | `keep=` | C `plan.rs` (`kept_keys`), catalog `kept`, `fg.ops.keeps`, `PlanError::Keep*` | covered | – (legacy keys and `kept_calls` deleted, K-OLD: if.:947, :2286) |
| UA071 | `keep=` errors | C `plan.rs`, `PlanError::KeepAndRefresh`/`KeepNotRun`/`KeepNotPerRow`/`KeepNoOtherCode`/`KeepGroup` | covered | – (if.:1437-1441) |
| UA072 | `limit=` | `JobPlan.limit`, `cap`, catalog `limited`, `Inputs.limit`, `checks::check` | covered | — |
| UA073 | job `name=` | `RunRequest.name`, catalog `jobs` | covered | — |
| UA074 | step upstream with code behind | `PlanError::Stale`, `StaleStep`, `Recorded`, `checks::check`, `Tables::head` (`Head.rows`) | covered | – (`Head.rows` answers row counts, if.:975-978) |
| UA075 | reading a `limit=` sample | `PlanError::Stale`, `Recorded` | covered | — |
| UA076 | rows no job computed | `PlanError::Stale`, `Recorded` | covered | — |
| UA077 | listed editable table nobody reads | `PlanError::EditableUnread` | covered | — |
| UA078 | waits downstream of a followed node | `PlanError::FollowNeedsComplete` | covered | — |
| UA079 | table read directly and through an unlisted op | `PlanError::ReadTwice` | covered | — |
| UA080 | exempt reads | `checks::check`, `InputHead`, `Tables::open`, catalog `jobs`, `SqlEngine` job refs through `CatalogView::head` (`VersionRef::Job`), §3.3 `head` | covered | – (job refs resolve from `Committed` notices or `head{at: Job}` from `table_versions`, never by listing tags: if. §4.5 :2230, §6.4 :2615) |
| UA081 | `p.diagram` | `ProjectHost::draw`, `Backend.diagram`, `describe` | covered | – (rows sampled by a data node, one query for all boxes, K-COORDREAD: if.:1544-1546, §3.3 :2036) |
| UA082 | recipes and stale cells | `CatalogTx::define_recipe`, `RecipeConflict`, `__fg_recipe_<c>`, py `graph/refs.py`, `ProjectHost::sql`/`Backend.sql` with the client's recipes | covered | – (if.:1540-1541, :1820, §3.3 :2032) |
| UA083 | `del t[col]` | `ProjectHost::delete_recipe`, `gc::collect`, `Coverage` | covered | count differs from the case: the plan sends `delete_recipe` at `del` (1 control round trip, off any job path), the case expects 0 at `del` with the removal recorded by the next run (usecases-api:1744-1745); decided under K-SMALL (if. §9.1 :2842, :2852; §6.3 :2580) |
| UA084 | `t.of(T)` | `NodeKind::Of`, `OfOp`, §4.2 yields columns, `Tables::declare` | covered | — |
| UA085 | `.result` | `result_call_key`, `ArgValue::Value`, `Ctx`, `DependsOn::Call`, `LeaseSpec.values` | covered | – (as UA015: if.:674-675, :811) |
| UA086 | recipe defined in another script | as UA065 (`stored_recipes`) | covered | – (as UA065) |
| UA087 | stored recipe whose op changed | py `project.py`, `cache/keys.py`, `stored_recipes` (`StoredRecipe.rows`) | covered | – (the lookup reply carries rows, if.:1566, :2031) |
| UA088 | edit to reached code | py `op_key`, catalog `ops` (reaches), `cell_keys` | covered | — |
| UA089 | formatting keeps the key | py `cache/keys.py` | covered | — |
| UA090 | package bump | py `lock_versions`/`env_packages`/`git_state`, `PlanError::PackageNotLocked` | covered | – (if.:1448; §9.1 :2848 maps UA090 to §2.4 `PlanError`) |
| UA091 | code bundle upload | py `workers/bundle.py` (`Bundles`), py `project.py` uploaded-bundle record, `Backend.upload_bundle`, `Backend.submit` (bundle by hash), §3.3 `upload_bundle`/`submit`, catalog `jobs.bundle` | partly | the client skips the upload by its on-disk record per store (if.:263, :1811, §3.3 :2029), but no rule drops that record after a refused run, which the case needs (`test_a_bundle_uploaded_for_a_refused_run_is_uploaded_again`, usecases-api:1886-1887) |


### 1.2 `usecases-streaming.md` (US001–US092)

Totals: 81 covered, 11 partly (US002, US008, US010, US019, US033, US044, US073, US082, US083, US086, US089), 0 missing. Six partly rows (US033, US044, US082, US083, US086, US089) follow from one design decision: §5.6 handles every node loss as a whole re-lease of the job (interfaces.md:2444-2461, R7-B3), so streaming calls on surviving nodes restart too; their results stay exact.

| ID | Title | Interface items | Status | Missing |
|---|---|---|---|---|
| US001 | N→M trainer, metrics + checkpoint | `StreamOp`, `run_stage`, `cursor_column`, `LeaseSpec.inputs`, `Pipe<WorkerBatch>`, `Publish`, `Part.inline`, `Part.pack`, `Trigger::BlobPack`, `DependsOn::BlobPack` (W = 6 for US001, interfaces.md:2407), `Committer::commit`, §5.4, §5.5, catalog `calls.cursor`, `jobs.inputs`, `Tables::tag_put` | covered | – |
| US002 | N→1 gives a Value | `StreamOp` (Reduce/Value), `result_call_key`, `Return` (files as blobs, §3.2), `Publish.calls`/`CallRecord`, catalog `calls.result_blob`, `LeaseSpec.values`, `call_blob` | partly | the value is a result blob named by `calls.result_blob` (interfaces.md:2267) and `LeaseSpec.values` (:810-811), but no item says how the node publishes it (which part, `blobs.lance` and `DependsOn::BlobPack` for the call record) or that the kept `CallRecord` (:921, no field list) carries its hash |
| US003 | N→1 over in-job rows | `LiveLog::read`/`close`, `DependsOn::Rows`, `DependsOn::Call`, `Publish.calls`, §5.2 step 8, §5.4 | covered | – |
| US004 | rerun is a hit | `ProjectHost::plan`, `Catalog::find_call`, `Planned.work = None`, `Coverage::uncovered`, `CallPlan` hits, §5.5 step 5 (`Maintenance::Records` into `calls_recent`, §8 Q16; gate row 2 passes, §9.5), `Tables::tag_put` | covered | – |
| US005 | continue with `resume=` | `resume_rule` → `Resume::Continue`, `PrevCall`, `CallPlan.resume` (per bucket, `YieldPoint.yields_version`/`.fragment`, interfaces.md:903-905, :953), `last_resume`, `Coverage::uncovered`, `LeaseSpec.fragments`, `Kind::Replayed` | covered | – |
| US006 | rewind on update | `Resume::Rewind`, `NodePublisher::drop_after`, `DeleteRows::Pos`, `resolve_deletes` at take, `PartKind::Update`, §5.3 step 2.4 (one transaction per cycle; §9.1, interfaces.md:2848) | covered | – |
| US007 | multi-pass → new call | `Resume::New`, `LiveLog` spill, `Pipe<StoreRead>`, `Tables::tag_put`, §5.4 "Job refs", `SqlEngine::sql` | covered | – |
| US008 | no `resume=` → new call | `Resume::New`, `NodePublisher::drop_after`, `DeleteRows::Pos`, `PartKind::Update`, §5.3 step 2 | partly | one version per cycle is decided (§9.1, interfaces.md:2848); no item says how a new call in a later job names the previous call's committed yields for deletion: `drop_after` (:1763-1769, :1792) and `LeaseSpec.rerun` (:793-797) cover the same call or an earlier attempt in one job |
| US009 | epochs over in-job input | `LiveLog`, `DependsOn::Rows`, `cursor_column`, `OpCache::entries`, `write_cells`, catalog `calls.cursor` | covered | – |
| US010 | later pass reads evicted segments | `LiveLog::committed` (evict, read back from committed fragments), `Committed.version`/`.ranges`/`.fragments`, `ControlPlane::committed`, `ControlPlane::head`, `BlockCache::read_ahead`, `Pipe<StoreRead>`, `StageEnd.waits` | partly | the full notice (with `fragments`) goes to followers, SQL servers, a loop's live reader and, when `schema` is set, lease holders (interfaces.md:698-701); the trainer's node is none of these and gets a header-only notice (§5.3 step 6, :2393), so reading evicted segments back needs a `head` request (+1 NC per pass) that the case does not count |
| US011 | validation stream after resume | `NodePublisher::last_pending`, `last_resume`, `CallCursor`, `resume_point`, `LiveLog` | covered | – |
| US012 | row + stream param | `RowOp`, `LiveLog::wait_beyond`, `Read`/`Rows`, `Identities::table` | covered | – |
| US013 | failing row skipped | `run_stage` retries, `StageEnd.failed`, `fg.errors` Append part, §5.5 step 3 (`rows_outcome`), `JobOutcome::Partial` | covered | – |
| US014 | in-job failure with `resume=` | `NodePublisher::last_pending`, `last_resume`, `NodePublisher::drop_after` (unsent rows dropped; published ones withdrawn by a later `DeleteRows::Pos` part), `resolve_deletes` at take, §5.2 step 2 (FIFO), §5.3 step 2.4 (the withdrawal lands with the yields it withdraws, one version, interfaces.md:2381) | covered | – |
| US015 | failure without `resume=` | `NodePublisher::drop_after`, `DeleteRows::Pos`, `PartKind::Update`, §5.3 step 2.4 | covered | – |
| US016 | `FOR VERSION AS OF '<call>'` | `cursor_column`, `Committed`, §5.2 step 6 (inline `_cursor` filled with the version that met its `DependsOn::Rows`, interfaces.md:2358), §5.4, `calls.cursor`, `SqlEngine::sql`, `sql/refs.rs` ("job is running", :1331-1332) | covered | – |
| US017 | two concurrent first runs | `ProjectHost::plan`, `RunningCalls` (call key → end watch, interfaces.md:1619-1621), §5.1 "running calls" (:2322) | covered | – |
| US018 | trainer on m2, f0 from m1 | `Lease`, `LeaseSpec.peers`, `Push`, `Pipe<EdgePush>`, `remote_edge`, `route`, `Pipe<StorePut>`, `DependsOn::BlobPack`, `DependsOn::Cells` (op files on existing rows, interfaces.md:676), §5.4 | covered | – |
| US019 | 2 GB checkpoints | `Pipe<StorePut>`/`PutPart`, `Blobs::put_file`, `Part.pack`, `Trigger::BlobPack`, `Pipe<BlobFetch>`, `Blobs::path` | partly | `Blobs::put_file(path, hash)` (interfaces.md:1248-1250) takes the hash up front, so it uploads a finished file: the last checkpoint's whole upload is on the job-end path, where the case counts only its last part and the complete (no multipart that streams while the worker writes) |
| US020 | live metrics within an interval | `Trigger::Interval`, `Config.commit_interval`, `CellWriters::due`, `DependsOn::Cells`, `Committed` | covered | – |
| US021 | cross-node throughput | `Pipe<EdgePush>`, `EdgeKind::Stored` (`Bytes{floor: STORED_WINDOW}`), `Ack` | covered | – |
| US022 | cancel then continue | §5.7, `ProjectHost::cancel`, `Cancel`, `Trigger::Cancelled`, `Publish.lease_done`, cancel flag shown as `running` (no `cancelling` status, interfaces.md §5.7), `JobOutcome::Cancelled`, `CallPlan.resume` | covered | – |
| US023 | DDP 4 ranks, one node | `StreamOp` (DDP), `group_op_key`, `RankPlace`, `pool.rs` rank placement, `plan_placement` | covered | – |
| US024 | DDP across two machines | `plan_placement`, C `streaming.rs` (deals a DDP op's stored inputs to ranks by `_pos` range at planning, §9.1, interfaces.md:2848), `Push`, `LeaseSpec.peers`, `DependsOn::Rows` | covered | – |
| US025 | rank dies, group restarts | `processes.rs`, `pool.rs`, `NodePublisher::last_pending`, `last_resume` | covered | – |
| US026 | machine with 2 ranks lost | §5.6 whole re-lease (a DDP group restarts whole, interfaces.md:2455-2457), `partition_leases`, `check_generation`, `Fence`, `LeaseEnd::Moved` (unacked publishes dropped, :1640-1645), §5.3 step 1 (fenced parts acked None), `CallPlan.resume` | covered | – |
| US027 | count in key; `keep=` refused | `group_op_key`, `ProjectHost::plan` (`keep`), `PlanError::KeepGroup` (interfaces.md:1441) | covered | – |
| US028 | fewer rows than ranks | `StreamOp` (DDP), `JobPlan::cap` | covered | – |
| US029 | `by=` routing | `CallPlan.by`, `BY_BUCKETS`, `derive`, `StreamOp`, `LeaseSpec.positions` | covered | – |
| US030 | `by=` continue | `derive`, `resume_rule`, `CallPlan.resume` (one `YieldPoint` per bucket, interfaces.md:953), `Coverage::uncovered` | covered | – |
| US031 | delete rewinds its bucket | `ProjectHost::edit` (`Edit::Delete`), `write_edit`, `resume_rule`, `CallPlan.resume` per bucket, `NodePublisher::drop_after`, `DeleteRows::Pos` (by `_pos` and the bucket's `_call`) | covered | – |
| US032 | `by=` process dies | `pool.rs`, `NodePublisher::last_pending`, `last_resume` | covered | – |
| US033 | `by=` across machines, loss | §5.6 whole re-lease (new `Lease` with `peers` to every node), `Push`, `CallPlan.resume` (`YieldPoint.fragment`), `last_resume` | partly | §5.6 re-leases the whole job (interfaces.md:2455-2457, design R7-B3): the buckets on m1 and m2 also restart from their last committed yield and redo up to `commit_interval` of work (:2461); the case expects other buckets' rows not to be recomputed |
| US034 | `count` change with `by=` | `Identities::node`, `derive`, `Planned.work = None`, §5.5 step 5 (`Maintenance::Records`, as US004) | covered | – |
| US035 | ordered read of `by=` output | `LiveLog::order`, `ReadOrder`, `LeaseSpec.positions`, `write_cells`, `compact` (§4.2 "Table order"), `Order::Pos` | covered | – |
| US036 | source with `resume=` | `NodePublisher::last_pending`, `last_resume`, `CallPlan.resume` | covered | – |
| US037 | follow poller after node kill | `join`, `Hello.process_start`, §5.6 whole re-lease, `CallPlan.resume` (recomputed on every re-lease, `YieldPoint.fragment`), `last_resume`, `fg.calls`/`fg.covered` per commit (§4.6; interfaces.md:953, :2250, :2483), `Pipe<PublishLink>` | covered | – |
| US038 | RL loop on one node | `LoopPlan`, `Identities::loop_key`, `loops.rs`, `LiveLog`, `DependsOn::BlobPack`, `DependsOn::Rows` | covered | – |
| US039 | loop round across 2 nodes | `Push` (`RowKind::Blobs` for blobs ≤ 1 MiB, §3.1, interfaces.md:1935, K-BLOBEDGE; per hop passes, §9.5), `Pipe<EdgePush>`, `Pipe<BlobFetch>`, `Fetch`/`Blob` | covered | – |
| US040 | loop listing + hit | `Identities::loop_key`, `Catalog::find_call`, `Planned.work = None`, §5.5 step 5 (`Maintenance::Records`, as US004) | covered | – |
| US041 | killed loop resumes trainer | `CallPlan.resume` (`YieldPoint.fragment`, interfaces.md:953), `last_resume`, `LeaseSpec.inputs`, `Pipe<StoreRead>` | covered | – |
| US042 | wait inside loop rejected | `checks::check`, `PlanError::LoopWaits` | covered | – |
| US043 | edit inside loop rewinds | `ProjectHost::edit` (client → coordinator, 3 RTT, §9.2), `write_edit`, `Committed` (full notice with `fragments` to a loop's live reader, interfaces.md:698-701, :2393), `LiveLog::delete`/`changed_since`, `Resume::Rewind`, `NodePublisher::drop_after`, `DeleteRows::Pos` | covered | – |
| US044 | loop node lost | §5.6 whole re-lease, `LeaseSpec.positions` (original producer ids), `check_generation`, `Pipe<BlobFetch>`, `DependsOn::Rows` | partly | §5.6 re-leases the whole job (interfaces.md:2455-2457, design R7-B3), so `rl_update` on m2 also stops (`LeaseEnd::Moved`) and resumes from its last committed yield; the case expects it to keep running |
| US045 | co-training | `DependsOn::Rows`, §5.4 "Cycles" (mutually waiting parts taken in one round, interfaces.md:2411-2414, K-US7) | covered | – |
| US046 | outside append into follow | `JobPlan.follow`, `follow.rs`, client `append` → `ProjectHost::edit`, `write_edit`, `Committed.rows` (≤ 256 KB inline), `Trigger::Idle`/`ReaderWaits`, `Publish.now` (LJ044 passes, §9.4) | covered | – |
| US047 | follow update rewinds | as US043 and US006 | covered | – |
| US048 | followed set-based view | `Kind::Settled`, `follow.rs`, `ViewOp`, `SqlEngine::sql_over`, `ViewShape::SetBased`, `Kind::Deleted`, `DependsOn::Cells` (interfaces.md:676) | covered | – |
| US049 | append during settle | `Kind::Settled`, `follow.rs` | covered | – |
| US050 | follow survives coordinator restart | §5.6 coordinator restart, `Publisher::recover`, `fg.publishes`, `fg.ranges`, `fg.calls`/`fg.covered` per commit (§4.6), `jobs.json`, `NodePublisher` spill (interfaces.md:1739-1741, :2250, :2475), `LeaseReport`, `Pipe<PublishLink>`, §5.2 step 2 | covered | – |
| US051 | follow survives node loss | §5.6 whole re-lease, `Coverage::uncovered` (updated at commit, interfaces.md:1229-1231), `CallPlan.resume` (recomputed on every re-lease, :953), `partition_leases` | covered | – |
| US052 | clock source per tick | `StreamOp` (Source), `follow.rs`, `loops.rs`, `Trigger::Idle`/`ReaderWaits`/`Interval` (interfaces.md:1781-1782) | covered | – |
| US053 | follow rejects wait | `PlanError::FollowNeedsComplete` | covered | – |
| US054 | views over `fg.errors` stream | `Committed` (full notice with `fragments` to followers; §9.1 "US054 → §2.2 `Committed` receivers", interfaces.md:2848), `register_system`, `ViewOp` | covered | – |
| US055 | first actor call | `actor_open` (replies once placement picks the node, a notify, interfaces.md:2035), `ProjectHost::plan`, `Lease`, `ActorOp`, `ActorLink`, `transport/data.rs`, `actor_call` | covered | – |
| US056 | actor call, no `resume=` type | `actor_call`, `ActorOp`, `NodePublisher`, `Trigger::Interval` | covered | – |
| US057 | `resume=`-type reply after commit | `NodePublisher::flush` (returns that publish's ack, interfaces.md:1758-1759), `PublishAck`, `Published`, `ActorOp` (reply after the `Published` ack, :1793-1795), `Trigger::BlobPack` for a large state | covered | – |
| US058 | replay logged calls | `ActorOp`, `ActorLink`, `LeaseSpec.inputs` | covered | – |
| US059 | diverging call rewinds log | `ActorOp` (rewind), `NodePublisher::drop_after`, `DeleteRows::Pos`, `PartKind::Update` (one version per cycle, §9.1, interfaces.md:2848), `last_resume` | covered | – |
| US060 | idle stop, restart | `ActorOp`, §5.5, `CallPlan.resume` (the call log's last committed position, interfaces.md:953, :1793-1794), `last_resume` | covered | – |
| US061 | DDP actor over 2 nodes | `Push` (call-log edge, §3.3), `ActorOp` | covered | – |
| US062 | actor retries/timeouts | `ActorOp`, py `Worker`, `NodePublisher::last_pending`, `last_resume` | covered | – |
| US063 | killed actor process, resend | `ActorLink`, `ActorOp` | covered | – |
| US064 | actor node lost | §5.6 whole re-lease, `actor_open`, `ActorLink`, `CallPlan.resume` | covered | – |
| US065 | client dies | `NodePublisher`, `Trigger::Interval`, `ActorOp` | covered | – |
| US066 | relay | `server.rs` relay, `transport/data.rs` | covered | – |
| US067 | bounded calls/bytes | `ActorLink`, `ActorCall` link (§2.1) | covered | – |
| US068 | one driver; cancel | `actor_call`, `Cancel`, §5.7 | covered | – |
| US069 | inner two-live `_parent` join | `ViewOp` (`_parent` index), `ViewShape::RowLocal` | covered | – |
| US070 | LEFT two-live `_parent` join | `classify`, `ViewShape`, `RowKind::ParentEnded{call}` (interfaces.md:908, :948) | covered | – (settled after this pass: the case's children are the same job's 1→N output (`segs = cut(...)`, US069), so the plain LEFT JOIN streams with `RowKind::ParentEnded`, 0 extra steps; if. §2.4 `classify`, §9.7 C3) |
| US071 | N→1 over UNION ALL | `LiveLog::order`, `ReadOrder`, `ViewShape::RowLocal{union}`, `Push`, `DependsOn::Rows` | covered | – |
| US072 | two writers | `TableSource` (kept), `Writer`/`WriterRows`, `WritersOp`, `LeaseSpec.positions`, §5.3 (one transaction per cycle) | covered | – |
| US073 | ordered reader waits for writer k | `LiveLog` (spill), `LiveLog::committed` (evict, read back), `ControlPlane::head`, `StageEnd.waits`, `Progress`, `Budget` | partly | as US010: the ordered reader's node gets a header-only `Committed` (interfaces.md:698-701, :2393), so reading evicted segments back needs a `head` request the case does not count |
| US074 | endless writer before finite | `checks::check`, `PlanError::EndlessWriterFirst{reader, endless, finite}` (interfaces.md:1449) | covered | – |
| US075 | earlier-writer append rewinds | `resume_rule` (`changed_before`), `NodePublisher::drop_after` (§9.1 "US075 → §2.6 `drop_after`", interfaces.md:2848), `DeleteRows::Pos`, `PartKind::Update` | covered | – |
| US076 | per-row arrival order | `RowOp`, `LiveLog` | covered | – |
| US077 | `limit=` passes and ranks | `JobPlan.limit`, `JobPlan::cap`, `Inputs.limit`, `PlanError::Stale` | covered | – |
| US078 | limit in keys | `Inputs.limit`, `Identities::node` | covered | – |
| US079 | call end after commits | §5.3 step 6, `Publish.calls`, `DependsOn::Rows`, `DependsOn::Call`, `Publisher::recover`, `CatalogTx::record_calls` | covered | – |
| US080 | resent publish | `Part.seq` per (job, generation, table), FIFO take, §5.2 step 2, `fg.publishes` | covered | – |
| US081 | large yield waits for covering version | §5.4, `Committed`, `cursor_column`, `Pipe<StorePut>` | covered | – |
| US082 | producer lost, trainer runs | §5.6 whole re-lease, `partition_leases`, `check_generation`, `LeaseSpec.positions` (original producer ids), `LeaseSpec.rerun`, `Inbox`, `LeaseSpec.peers` | partly | §5.6 re-leases the whole job (interfaces.md:2455-2457, design R7-B3): the non-`resume=` trainer on m2 ends with `LeaseEnd::Moved` and starts again, withdrawing its earlier yields (`LeaseSpec.rerun`, :793-797); the case expects only m1's stages to restart and the trainer never to restart |
| US083 | re-produced 1→N other children | `Inbox` (child `_id` set compare), §5.6 whole re-lease, `LeaseSpec.rerun`, `DeleteRows::Pos` (1→N children, §4.2) | partly | the whole re-lease restarts every reader of the job (interfaces.md:2455-2458), not only those that took the old child set (the design decision of §5.6; the `Inbox` child-set compare was removed after this pass, so the conflict with §5.6 step 4 is gone) |
| US084 | resume trainer read lost rows | §5.6 whole re-lease (replaces voiding and the rewind notice, interfaces.md:2455-2461), `check_generation`, §5.3 step 1 (fenced parts acked None), `LeaseEnd::Moved`, `CallPlan.resume`, `DependsOn::Rows` | covered | – |
| US085 | trainer node lost | §5.6 whole re-lease, `CallPlan.resume` (recomputed, `YieldPoint.fragment`, interfaces.md:953), `LeaseSpec.inputs`, `DependsOn::Cells`, `Pipe<BlobFetch>`, `Pipe<StoreRead>` | covered | – |
| US086 | N→1 survives producer loss | `Inbox`, §5.6 whole re-lease | partly | §5.6 re-leases the whole job (interfaces.md:2455-2457, design R7-B3): the N→1 call on m2 ends with `LeaseEnd::Moved` and starts again; the case expects it to keep running (its value is still equal) |
| US087 | paused node fenced | `check_generation`, `Fence`, `Error{kind:"Fenced"}`, §5.3 step 1 | covered | – |
| US088 | two-live join, parent node lost | `ViewOp`, §5.6 whole re-lease (every stage, the join included, redoes from committed state, interfaces.md:2455-2459), `DependsOn::Cells` (the join's output waits for the parents' cells) | covered | – |
| US089 | ordered reader, writer node lost | `LiveLog::order`, `Inbox`, §5.6 whole re-lease | partly | §5.6 re-leases the whole job (interfaces.md:2455-2458): the reader restarts from its last committed yield (from the start without `resume=`) and reads its producers' new streams from what is uncommitted, instead of going on from its last passed position; the result is equal |
| US090 | followed view, node lost mid-settle | `Kind::Settled` (per (stage, generation), voided on re-lease, interfaces.md:907-908), `DependsOn::Cells`, `Push.generation`, `follow.rs` | covered | – |
| US091 | gate Value stops trainer | `result_call_key`, `ArgValue::Value`, `Ctx`, `Push`, `DependsOn::Call` (interfaces.md:674-675) | covered | – |
| US092 | batch plan into training | `ViewOp`, `SqlEngine::sql_over`, `BlockCache::read_ahead`, `Pipe<BlobFetch>` | covered | – |

### 1.3 `usecases-storage.md` (UD001–UD080)

Totals: 73 covered, 7 partly (UD002, UD015, UD021, UD062, UD063, UD072, UD076), 0 missing. Checked against the current interfaces.md (2026-11-25); 8 of the covered rows (UD013, UD014, UD016, UD031, UD041, UD049, UD054, UD067) rest on an unverified point named in their Status cell.

| ID | Title | Interface items | Status | Missing |
|---|---|---|---|---|
| UD001 | rerun, nothing new | `Coverage::uncovered`, `Planned.work = None` (if.:1562-1563), `Maintenance::Records` into `system/calls_recent.lance` with `rows_cached` = the hits (§5.5 step 5, if.:2434; §4.6 "calls_recent"), `Tables::tag_put` (if.:990), `HeadsHandler`, input tags after the reply (§5.5 step 8) | covered | – (the one commit is to `calls_recent`, not to `t`, `cache:f` or `fg.calls`, kept for invariant 39, §8 Q16; gate case 2 passes, §9.5 if.:2918) |
| UD002 | rerun after 1,000 appended rows | `LeaseSpec.inputs`/`InputHead.manifest`, `LeaseSpec.caches`/`CacheHead`, `Tables::open`, `OpCache::probe`, `Part.inline`, `write_cells`, `FragmentRef::Id`, `PartKind::OpFiles`, `PartKind::Append` (if.:595-606), `CommitBatch` (one transaction per cycle, if.:1088-1130), `Committer::commit`, `Tables::tag_put`, `JobDone` | partly | `rows_cached` of covered, unread rows: no item adds the covered fragments' rows to the call record; `StageEnd.cached` (if.:1719) counts only probe hits of rows read, and §5.5 step 5 (if.:2434) sets `rows_cached` only for a hit-only job |
| UD003 | 10 edited rows → only their fragments | `Coverage::uncovered`, `Coverage::digest` per 65,536-row block over deletion offsets and per-field file paths (if.:1236-1239), editable update as one `Update` version (§4.2 "Editable tables", if.:2176), `OpCache::probe`, `LeaseSpec.inputs` | covered | – |
| UD004 | another op's cells keep coverage | `write_cells`, `CellWriters`, `PartKind::OpFiles` (one op file per (fragment, op), §4.2 "Data files"), `Coverage::digest(fragment, block, columns)` over the named columns' file paths only (if.:1236-1239) | covered | – |
| UD005 | swapped arguments recompute | `Coverage::digest`, `CellWriters::due`, `NodePublisher::trigger`, `StorePut`, `Committer::commit` | covered | – |
| UD006 | retyped sibling field | `Maintenance::Widen` moves the whole top-level column to new files (§4.2 "Types" rule 2, if.:2143), `Coverage::digest` per-field file paths (if.:1236-1239), `Coverage::uncovered`, `OpCache::probe` | covered | – |
| UD007 | slice cell hits for full table | `OpCache::probe`, `Variant::misses`, `cell_keys`, `CacheHead` | covered | – |
| UD008 | same op over another table hits | `OpCache::probe`, `CacheHead`, `IndexPages`, input tags (§5.5 step 8) | covered | – |
| UD009 | code change, early cutoff | `Identities::node`, `cell_keys`, `OpCache::probe` | covered | – |
| UD010 | package bump re-keys importers | py `op_key`, `env_packages`, `lock_versions` (if.:1872-1876) | covered | – |
| UD011 | `keep=` computes nothing | `ProjectHost::plan` (`kept_keys`), catalog `kept`, `fg.ops.keeps`, `Catalog::kept` (if.:1310), no legacy keys (§6.2 if.:2562, §2.2 if.:947) | covered | – |
| UD012 | `keep=` across two edits | as UD011 | covered | – |
| UD013 | `refresh=[op]` replaces cache entries | `JobPlan.refresh`, `run_stage`, `DeleteRows::Keys` (cache `__fg_key IN`, if.:1020), cache Delete part resolved through `__fg_key_idx` (§4.3 "Deletes", if.:2190; §6.2 if.:2561), `gc::collect` | covered (unverified: when the coordinator queues the `Keys` Delete against the job's new entries of the same keys; `resolve_deletes` also matches lower-seq parts of the same cycle, if.:1005-1007) | – |
| UD014 | `refresh={op: slice}` | `JobPlan.slices`, slice SQL evaluated on the leased node (§6.2 if.:2561), `ProjectHost::plan`, `DeleteRows::Keys` (if.:1020), `PartKind::Delete`, `resolve_deletes` (if.:1010) | covered (unverified: as UD013) | – |
| UD015 | tombstoned key misses in another table | `Identities::node` mixes `Inputs.tombstones` (if.:1415-1421), catalog `counters` row `tombstone:<op>` (if.:2295), `OpCache::probe` | partly | the counter is raised only by `p.drop("cache:<op>")` (if.:2295, :2191, :2302), not by `refresh={op: slice}`, so after UD014 `other`'s base and coverage stay and its old cells of the replaced keys are kept; the case needs the slice refresh to change the base (usecases-storage.md:375-376) |
| UD016 | `keep=` + sliced refresh on one op | `ProjectHost::plan` (`kept_keys`), `JobPlan.slices`, catalog `kept`, as UD014 | covered (unverified: whether `PlanError::KeepAndRefresh{op}` (if.:1437) also refuses a slice refresh; today's check reads only `RunRequest.refresh`, `crates/coordinator/src/coordinator.rs:334`) | – |
| UD017 | `refresh=` of an op not run | `checks::check`, `PlanError::RefreshNotRun{op}` (if.:1436) | covered | – |
| UD018 | upstream code changed | `PlanError::Stale`, `StaleStep`, `Recorded`, catalog `codes`, `Head.rows` | covered | – |
| UD019 | stored column no job computed | `PlanError::Stale` (`StaleStep.job = None`) | covered | – |
| UD020 | recipe hides stale cells | catalog `recipes`, `__fg_recipe_<c>`, `SqlEngine::sql`, `gc::collect` | covered | – |
| UD021 | failed rows → `partial` | `JobOutcome::Partial`, `rows_outcome` (§5.5 step 3), `Publish.calls`, `Publish.covered`, `Coverage::record` ("Fragments with failed rows get no row", if.:1232), `fg.errors` parts | partly | no item states that failed rows get no `OpCache::entries` row (if.:1211-1212); the case wants no `cache:` entry for them |
| UD022 | all rows fail → `failed` | `JobOutcome::Failed`, `CatalogTx::set_job_status` | covered | – |
| UD023 | 1→N refresh keeps only new children | `DeleteRows::Pos{lo: P, hi: P⁺}` in the same part as the first new children, so the part is `PartKind::Update` (§4.2 "1→N children", if.:2169-2175), `LeaseSpec.replace_children`/`rerun` (if.:793-801), `resolve_deletes` at take, `Committer::commit` | covered | – |
| UD024 | compaction carries coverage | `compact` → `RewriteGroup`s riding the next `Update` (`CommitBatch.rewrites`, if.:1118-1123), `Coverage::carry` (if.:1234), §4.2 "Compaction" | covered | – |
| UD025 | coverage of 15k fragments in memory | `Coverage::load`, `Catalog::coverage`, §5.1; ≤ 485 fragments per 1B rows at rest (§4.2 "Manifest bound") | covered | – |
| UD026 | `t.append` | `Backend.append` → client→coordinator `append` (§3.3 if.:2026), `ProjectHost::edit` (`_pos` from the in-memory `pos` block, if.:1521-1531), `write_edit`, `Edit::Append`, `table_versions` row on every commit, kind `Edit`, `job` NULL (if.:2263, :1325), `Upload` past 16 MiB (§3.1 "Edits") | covered | – (§9.2: 3 round trips, C 450 / D 190; §9.4 "Edits" pass) |
| UD027 | `t.update` then rerun | `Edit::Update`, `write_edit` (checks ids, reads unchanged columns for a partial update, if.:1028-1036), `PartKind::Update` (deletion file ∥ new-row file, one version), `Coverage::digest` (if.:1236-1239) | covered | – (§9.2: 3 store requests, 3 round trips) |
| UD028 | `t.delete`; views drop the row | `Edit::Delete`, `DeleteRows::Ids`, `resolve_deletes`, `PartKind::Delete`, `Coverage::digest` over the block's deletion offsets (if.:1236-1238), `ViewOp`, `SqlEngine::sql_over` | covered | – |
| UD029 | two clients edit at once | `ProjectHost::edit`: an edit arriving while its table's cycle is in flight rides the next cycle, in receive order (if.:1525-1531), `Pipe<TableCommit>` `Count(1)`, `table_versions` per commit (if.:2263) | covered | – (two clients: the second edit waits for the first cycle, so each gets its own version; only edits that wait together share one, §9.2) |
| UD030 | editing a missing row fails | `write_edit` checks every `_id` of an update or delete through `__fg_id_idx` and names the missing ones (if.:1028-1029), `Error.ids` (§3.2 if.:1972) | covered | – |
| UD031 | literal rows A→B→A | `Backend.sync_literal` → client→coordinator `sync_literal` (if.:2027), `sync_literal` `_id` diff into parts (if.:1038-1041), tag `literal-<hash24>` moved and other `literal-*` deleted (§4.5 if.:2229), `Tables::tag_put`, `Tables::tag_delete` | covered (unverified: whether the client skips sending the rows when the hash is unchanged; the request carries rows and hash, if.:2027) | – |
| UD032 | edit while a follow job reads | `Committed` after the edit's commit (§5.3 step 6), `ControlPlane::committed`, `follow.rs`, `Kind::Settled`, edit path §9.2 | covered | – (§9.4 LJ044 pass) |
| UD033 | edit during a batch job | `LeaseSpec.inputs`, catalog `jobs.inputs` | covered | – |
| UD034 | `FOR VERSION AS OF '<job>'` | `SqlEngine::new(tables, CatalogView)` (if.:1333-1340), `ControlPlane::head` / node→coordinator `head{at: VersionRef}` (if.:936, :2000), `sql/refs.rs`, §5.4 "Job refs" | covered | – (§9.4 LJ057 pass) |
| UD035 | `FOR VERSION AS OF '<call>'` | `SqlEngine::sql`, `VersionRef::Call` (if.:902), `CallCursor`, `cursor_column`, `DependsOn::Rows` | covered | – |
| UD036 | running job or hit id is an error | `CatalogView::job_status` / node→coordinator `job_status` (if.:1335, :2001), `sql/refs.rs` raises "job is running" and "not a call" (if.:1331-1332, §5.4 "Job refs" rule 3) | covered | – |
| UD037 | `fg.versions`, outside readers at a tag | catalog `table_versions` row on every coordinator commit (if.:2263), `CatalogTx::record_versions`, `register_system`, `fg.versions` kinds job and edit (if.:2605), job tags (§4.5) | covered | – |
| UD038 | output tags before reply, inputs after | `Tables::tag_put` (put-if-absent, no HEAD, if.:987-990), §4.5, §5.5 steps 4 and 8, `HeadsHandler` | covered | – |
| UD039 | rows added since a job | `SqlEngine::sql_over`, `ViewOp`, `DependsOn::Rows`, §5.4 | covered | – |
| UD040 | `p.drop(table)` | `ProjectHost::drop` (if.:1533), `gc::drop_plan` (if.:1378-1384), `Maintenance::Overwrite` (if.:1141), `Coverage::remove` (if.:1235), `Publisher::submit_batch`, catalog `drops` | covered | – |
| UD041 | drop a writer's table; refused while used | `ProjectHost::drop`, `gc::drop_plan` with its refusals (if.:1380-1383), `DeleteRows::Source` (if.:1021), `resolve_deletes` | covered (unverified: whether the refusal text names the job; `drop_plan` states the refusal, not its text) | – |
| UD042 | `p.drop(job)` | `ProjectHost::drop` (job id form, if.:1532-1533), `gc::drop_plan` with the job refusals (if.:1378-1384), `Tables::tag_delete` (if.:991), `DeleteRows::Job` (if.:1022), client→coordinator `drop` (if.:2034), catalog `jobs`, `calls`, `job_graphs`, `job_code` | covered | – (settled after this pass: `drop_plan` now deletes the job's `fg.calls`/`fg.errors`/`fg.logs` rows by `DeleteRows::Job` in one cycle of each; user tables get no commit, if. §2.3 `drop_plan`) |
| UD043 | `p.drop("cache:<op>")` | `ProjectHost::drop`, `gc::drop_plan`: a durable tombstone increment, then a `Delete` of every fragment (if.:1378-1379, §4.3 "Drop" if.:2191), `Inputs.tombstones` in the key (if.:1415-1416), `Coverage::remove` (if.:1235) | covered | – |
| UD044 | hourly retention, `p.gc()` | `GC_INTERVAL` (hourly, if.:1363), `ProjectHost::gc(None)` from the server's sweep (if.:1536-1538), `gc::collect` (tags first via `Tables::tag_delete`, commits returned to the queue, if.:1364-1373), compaction rule 4 riding the next `Update` (if.:2130), `Collected`, catalog `collected`, `FG_RETENTION` | covered | – |
| UD045 | `p.gc(table)` | `ProjectHost::gc(target)` (if.:1538), `gc::collect(.., target, ..)` (if.:1373), `Backend.gc(target)` (if.:1830), client→coordinator `gc{target}` (if.:2033) | covered | – |
| UD046 | `job.pin()` | `ProjectHost::pin`, catalog `jobs.pinned`, `gc::collect`, `Tables::tag_put` | covered | – |
| UD047 | `VersionGone` | `sql/refs.rs` raises `VersionGone{job}` (if.:1331), `ProjectHost::plan` for views (§6.3 if.:2597), §5.4 "Job refs" rule 3 | covered | – |
| UD048 | gc beside a running job | `gc::collect` spares `Publisher::live_files` and the head's files (if.:1364-1372, :1588-1589), `compact(open)` skips leased and uncovered fragments (if.:1065, §4.2 "Compaction"), `Part.known` and the deleted-hash set (§4.4 "Blobs named without being written", §5.2 step 7) | covered | – |
| UD049 | gc of op caches and removed columns | `gc::collect` (`Collected.cache_entries_removed`, `columns_dropped`), `Maintenance::DropColumns` (if.:1140), `Coverage::remove(table, consumer, column)` (if.:1235), `ProjectHost::delete_recipe`, compaction rule 4 (if.:2130) | covered (unverified: how `collect` picks the older entries of a key; the rule is `docs/features/cache.md`'s, not restated in if.) | – |
| UD050 | takedown erases a row and its blob | `Edit::Delete`, compaction rule 4 (mostly deleted fragments rewritten, if.:2130), `gc::collect`, `Blobs::prune` (pack rewrite and Delete of dead hashes, if.:1261-1265, §4.4 "gc") | covered | – |
| UD051 | `fg gc` on a claimed store | `Store::check_not_claimed`, `Store::claim_commits` | covered | – |
| UD052 | small blobs inline | `Part.inline`, `Part.pack`, `Trigger::BlobPack` (sent at once, alone, if.:1784), §5.3 trigger (d), `DependsOn::BlobPack` met when the `blobs.lance` version is committed (if.:668-671), one coordinator pack per cycle (§4.4), `Blobs::known` (if.:1251-1252) | covered | – |
| UD053 | 320 KB pack PUT by the node | `Blobs::put_pack`, `StorePut`, `Part.pack`, `DependsOn::BlobPack` (§5.4 "BlobPack") | covered | – |
| UD054 | 10 blobs of 2 GB | `Blobs::put_file` streams a file as one pack through `Pipe<StorePut>` (if.:1248-1250), `StorePut` multipart with `Complete` (§2.1 if.:505), `Window::Bytes`, `BlobFetch`, `Blobs::path` | covered (unverified: whether parts upload while the worker still writes; `put_file` takes a finished path, if.:1250) | – |
| UD055 | 10,000 small files, one pack | `Blobs::put_pack`, `PackFile`, `StorePut` | covered | – |
| UD056 | a stored blob is not stored again | `Blobs::known` (`hash_idx` probe, if.:1251-1252), §4.4 "Dedup", data node `has_blob` | covered | – |
| UD057 | blob from a peer, then the store | `Blobs::fetch`, `Blobs::locate` (if.:1253-1255), `BlobLoc`, `BlobFetch`, `StoreRead`, `Fetch`/`Blob`, `Blobs::path` | covered | – |
| UD058 | `disk_cache=True` | `BlockCache`, `TableSpec.disk_cache`, catalog `disk_cached`, `InputHead.manifest` | covered | – |
| UD059 | one disk budget per node | `BlockCache::open`, `BlockCache::sweep`, `BlockCache::pin` (pins, and a priority class for `disk_cache` tables, if.:1275), §4.1 node disk cache (if.:2094) | covered | – |
| UD060 | `p.get` of a Value and a blob | `call_blob`, `Backend.blob_path`, `Catalog::latest_call` by `calls_by_base` (no `kept_calls`, if.:953), `Blobs::fetch` | covered | – |
| UD061 | `store=` another root | `ProjectHost::open_store`, `Store::open`, catalog `locations`, `stores`, `probe_stores` | covered | – |
| UD062 | moving a table to another root | `ProjectHost::open_store`, `Tables::copy_to` (`store=` move, if.:994), `Collected.copies_removed` (if.:1376) | partly | no item copies the blobs of the latest and tagged versions to the new root: `copy_to` names a table only (if.:994) and `Blobs` has no copy method (if.:1243-1266) |
| UD063 | root seen by some nodes, or lost | `probe_stores`, `plan_placement`, `PlanError::StoreUnseen{uri, store_id, nodes}` (if.:1446), store deadline → `Publish.error` (if.:476, :541-543) | partly | `StoreUnseen.nodes` is `Vec<String>` (if.:1446): it names the nodes, not why each does not see the root |
| UD064 | `index=` and zone maps | `index=` rides `declare`/`RunRequest` (`set_index` deleted, if.:2028), `index_column`, `drop_index`, `Maintenance::CreateIndex`/`DropIndex` (if.:1138-1139), `IndexKind` | covered | – |
| UD065 | cache index delta segments | `OpCache::index_delta` (if.:1213-1220), `Maintenance::CreateIndex`, `IndexPages`, `CacheHead` | covered | – |
| UD066 | compaction while a job writes | `compact` over closed, covered fragments of running jobs too (§4.2 "Compaction" rules 1-4, if.:2112-2131), groups ride the next `Update` and never start a cycle (`Publisher::submit_rewrites`, if.:1576-1579), check at take (`RewriteGroup`, if.:1144-1150) | covered | – |
| UD067 | manifest at 15k fragments | `Committer::commit`, `HeadsHandler`, §4.2 "Manifest bound" (1B rows: ≈ 207 KB of entries, ≤ 448,880 B with the inline transaction and properties, if.:2106-2107) | covered (unverified: entry bytes until step 8.7 measures them, if.:2106) | – |
| UD068 | `p.sql` / `fg sql` | data node `sql`, `SqlStream`, `SqlEngine::new(tables, CatalogView)` (no catalog on nodes, if.:1328-1340), `Committed.fragments` to nodes serving SQL (§2.2), `head` request (if.:2000), `Tables::open` | covered | – |
| UD069 | catalog-only `fg.*` queries | client→coordinator `sql`, `register_system`, `tables/sizes.rs` | covered | – |
| UD070 | `fg.calls`/`errors`/`logs` during a job | `NodePublisher`, `Trigger::Interval`, `fg.*` Append parts, `index_column`, query path as UD068, `job_status` (if.:2001) | covered | – |
| UD071 | `fg.edges`, `fg.workers`, `fg.nodes` | `Fleet` (with `Access`, if.:1354-1360), `Progress` push, node→coordinator `fleet` | covered | – |
| UD072 | external snapshot input and rerun | `sql/external.rs`, `Inputs.versions`, catalog `jobs.inputs`, `FragKey::Path` (if.:1225-1226), `PlanError::ExternalDeletes` (if.:1451) | partly | external files cannot reach the lease or the plan: `LeaseSpec.coverage` and `Uncovered.fragments` are `Vec<u64>` (if.:787, :1565) and `Coverage::digest` takes a Lance `Fragment` (if.:1239); the rerun's snapshot check ∥ tags (redesign-requests.md P9) is not stated in if. (grep "snapshot" hits only :1450) |
| UD073 | unversioned external in a stored view | `PlanError::ExternalUnversioned{table, snapshot}` (if.:1450) | covered | – |
| UD074 | another project's table | `LeaseSpec.inputs`, `ProjectHost` per project, auth `readable` | covered | – |
| UD075 | `fg share`, `--revoke` | `share`, catalog `shares`, auth | covered | – |
| UD076 | catalog rebuild from the store | `ProjectHost::open` → `Publisher::recover` over every table (if.:1492-1496, :1582-1587), `fg.job` on every version (§4.6 if.:2243), `fg.codes`, a lost catalog rebuilt from version 1 of each table (§6.6 if.:2653) | partly | no item rewrites missing tags; `recover` names `table_versions`, `calls` and `covered` rows (if.:1583-1586), not the `codes`/`limited` rows §6.6 says come from `fg.codes`; the cost of reading every version from 1 is not counted |
| UD077 | coordinator restart during a job | `Publisher::recover` (failed-row counts in `Recovered.failed`, if.:1585, :1596), `NodePublisher` disk spill (if.:1739-1742), `fg.publishes`, `fg.ranges`, `PublishLink` `Retry` with no deadline (if.:478), §5.2 step 2, §5.6 "Coordinator restart" | covered | – |
| UD078 | outside writer commits | `HeadsHandler`, §5.3 step 5 | covered | – |
| UD079 | duplicate `_id` across publishes | `Part.ids`, id tail, `IdFilter`, `__fg_id_idx` check (§5.2 step 3, if.:2348-2352), `DuplicateId` with `Error.ids` (if.:921, :1972) | covered | – |
| UD080 | two writers into one table | `Publisher`, `PartKind::Append`, `WritersOp`, `_source` | covered | – |

### 1.4 `usecases-cluster.md` (UC001–UC084)

Totals: 79 covered, 5 partly (UC002, UC010, UC013, UC055, UC072), 0 missing.

| ID | Title | Interface items | Status | Missing |
|---|---|---|---|---|
| UC001 | same tables, test mode and cluster | `ProjectHost` (`impl ControlPlane`, if.:1558), `Publisher`, `Committer::commit`, `HeadsHandler` (:1190-1198), `submit`, `Lease`/`LeaseSpec`, `Publish`/`Published`, `JobDone`; one commit path for test mode and cluster (§5 intro, :2312), §5.5 | covered | – |
| UC002 | other process reads test-mode progress | `ProjectHost::progress`, `CatalogTx`, catalog `job_graphs.progress` written in every commit's catalog transaction in test mode (§5.3 step 6, if.:2398); `fg.calls`/`fg.errors`/`fg.logs` in Lance before the reply (§5.5 step 2) | partly | the write side is per commit (:2398), but no item says how process B reads it: `Job.progress()` is "in-memory counters from `Progress` pushes" (§6.3, :2589). Also `calls_recent` pending records live only in the writer's memory (§4.6, :2252), so B's `fg.calls` may miss a hit-only job's records (unverified) |
| UC003 | `fg server` first start | `ServerOptions`, `Server::new`, `Server::start`, `tls.rs Authority`, `auth/registry.rs`, `jobs.json` (`JobEntry`, `Cancelled`, `Ended` lines, §4.1 :2072-2076), `authenticate`, `write_contract` (contract 4, §9.1 :2848) | covered | – |
| UC004 | `fg node` joins | `NodeHost::run`, `NodeOptions`, `Hello`, `join`, `check::missing` (§6.5 :2626), `IndexPages` pushed at join (§4.2 "Indexes" :2181, §8 Q10 :2800), `Fleet` | covered | – |
| UC005 | restarted node keeps its id | `join`, `nodes.rs`; a new `Hello.process_start` fences and re-leases the whole job (§5.6 table :2449); `partition_leases` (:1614-1618), §5.6 | covered | – |
| UC006 | boot to first row, warm and cold worker | `submit`, `ProjectHost::plan`, `Planned`, `LeaseSpec.inputs`/`caches`/`graph_hash`, `CacheHead`, `OpCache::probe`, `Pipe<StoreRead>`, `WorkerBatch`, catalog `workers`; workers start on lease receipt beside the input read (§9.1 LJ003, :2848); env check per lock digest (`env.rs`, :2704); gate: §9.5 "1 Boot, first row" pass | covered (unverified: framework CPU budgets of §9.5 are unmeasured, R5-N7) | – |
| UC007 | node link drops 3 s | `Hello.leases` (`LeaseReport`, :822-833, :1947), `Hello.process_start`; §5.6 "Node rejoin" adopts the lease (:2463-2467); grace `FG_REJOIN_GRACE_MS` (:2448); `PublishLink` no deadline and spill (§2.1 :478, `NodePublisher` :1739-1742); §5.2 step 2 | covered | – |
| UC008 | node killed mid cells | §5.6 whole re-lease (:2444-2459), `partition_leases`, `check_generation`, `Fence`, `Coverage::uncovered`; `LeaseSpec.positions` (several `LeasedRange` per table with producer id and committed prefix, :788-792, :820) | covered | – |
| UC009 | power loss | `liveness.rs DEAD_PEER`, no `Progress` for `DEAD_PEER` + grace = lost (§5.6 table :2448), §5.6 | covered | – |
| UC010 | 1→N scraper killed mid-call | `ExpandOp`, `DeleteRows::Pos` in the first new-children part (`PartKind::Update`, §4.2 "1→N children" :2169-2175), `LeaseSpec.rerun` (:793-797), `Inbox` child-set compare (:1680-1681), `Push`, §5.6 | partly | the committed result is met (:2172-2174). The case's "only the readers that consumed the old set restart" is not: a whole re-lease ends every lease of the job with `LeaseEnd::Moved` (§5.6 step 2, :2456) and edge streams restart per generation (:2458) |
| UC011 | poller source killed | `CallPlan.resume` per bucket, recomputed from committed state on every re-lease (:953, §5.6 step 3 :2457), `last_resume`, `resume_rule`, `DependsOn::Rows`, §5.4 | covered | – |
| UC012 | `resume=` trainer killed | `CallPlan.resume` (:953), `last_resume`, `drop_after` (`DeleteRows::Pos` withdrawal, :1763-1769), `Pipe<BlobFetch>`, `DependsOn::Rows`, call refs (`VersionRef::Call`, §6.4 :2615) | covered (unverified: the open `VersionGone` bug of `test_continuous_dedup_resumes_from_its_last_yield_after_a_node_kill`, usecases-cluster.md:286-287, is not named in §9.7) | – |
| UC013 | upstream killed, trainer runs | `LeaseSpec.positions` hand-over with producer ids (:788-792), `Inbox` (generation check, resent rows dropped, :1676-1682), `remote_edge`, `Push`, `Pipe<EdgePush>`, `NodeRuntime::pushed`, §5.6 | partly | the case expects the trainer on m2 not to restart. A whole re-lease ends every lease of the job, m2's included, with `LeaseEnd::Moved` (§5.6 step 2, :2456; :1641-1644), and `LeaseSpec.rerun` withdraws a no-`resume=` call's committed yields (:793-797) |
| UC014 | DDP machine dies | `group_op_key`, `StreamOp`, `RankPlace`, `plan_placement`, `Cancel` with `calls` (a DDP group, :1965), `LeaseEnd::Moved` (group restarts whole, :1659-1661, :2456), `CallPlan.resume` (:953) | covered | – |
| UC015 | `by=` bucket machine dies | `BY_BUCKETS`, `derive`, `plan_placement`, `CallPlan.resume` per `by=` bucket (:953), `last_resume`, new `Lease` with `peers` and per-generation edge streams (§5.6 steps 2-4) | covered | – |
| UC016 | N→1 / set-based view node killed | `StreamOp`, `ViewOp`, `sql_over`, `LeaseSpec.inputs`, `LeaseSpec.peers`, `Committed`; consumers read producers' new streams from the start of what is uncommitted (§5.6 step 4, :2458) | covered | – |
| UC017 | actor node killed | `actor_open`, `ActorOp`, `ActorLink`, `actor_call`; resume point `CallPlan.resume` (:953, :1793-1795), §5.6 step 3 | covered | – |
| UC018 | follow node restarts, then edits | `Committed`, `RowKind::Settled`, `follow.rs`, `Hello.process_start` → whole re-lease (§5.6 :2449), `ProjectHost::edit`, `write_edit` (client → coordinator, §3.3 :2026); gate: §9.4 "Edits" pass (C 450 / D 190, §9.2) | covered | – |
| UC019 | node dies after its last publish | `Publish.lease_done`, `Publisher::settle`, `partition_leases` (no re-lease after `lease_done`, :1616), §5.6 step 2 (:2456), §5.5 | covered | – |
| UC020 | SIGSTOP node returns late | `Progress` liveness (§3.2 :1977, §5.6 table :2448), `check_generation`, `Hello.leases`, `Cancel` for a fenced lease (§5.6 "Node rejoin" steps 2-3, :2466-2467) | covered | – |
| UC021 | coordinator restart, one node | §5.6 "Coordinator restart" (:2469-2484), `Publisher::recover`, `fg.publishes`, `fg.ranges`, `jobs.json` (`JobEntry`), `Hello.leases`; unacked publishes, with their `calls`/`covered`, resent (§3.1 "Recovery" :1912); lease clocks pause (step 6, :2481) | covered | – |
| UC022 | coordinator restart, three nodes | §5.6 "Coordinator restart" steps 7-8 (:2482-2483), `jobs.json` (`JobEntry`), `Hello.leases` (`LeaseReport.partitions`/`positions`, :827-833), `partition_leases` previous holders (:1614-1618) | covered | – |
| UC023 | crash after commit, before ack | `fg.publishes`, `Publisher::recover`, §5.2 step 2 (a resent committed part is acked, :2344) | covered | – |
| UC024 | no node returns within G | §5.6 "Coordinator restart" step 8 (whole re-lease, :2483), generations, `Cancel` for a lease the fence refuses ("Node rejoin" step 2, :2466) | covered | – |
| UC025 | `jobs.json` lost, cancel | `ProjectHost::cancel`, `cancel`; a job no node holds ends `cancelled` at once (§5.7 step 2, :2491) | covered (unverified: that `wait` then reads `cancelled`, since §5.6 step 2 (:2472) has `wait` answer "unknown job" for a job missing from `jobs.json`) | – |
| UC026 | failed rows before restart → `partial` | `rows_outcome`, `fg.errors`, `Publisher::recover` rebuilds failed-row counts (:1582-1587, `Recovered.failed`), §5.6 step 4 (:2476) | covered | – |
| UC027 | client↔coordinator cut while waiting | py `Backend`/`Client`, `wait`; `Control` pipe: client redials for 60 s and resends `wait`/`progress`/`cancel`/`pin` with the same key (§2.1 "Control link" :479, links table :502, §3.3 :2014) | covered | – |
| UC028 | coordinator↔node cut > G | `check_generation`, `Fenced`, §5.6 node lost (:2448) and "Node rejoin" step 3 (fenced and cancelled, :2467), `gc::collect` (unnamed files older than `FG_RETENTION`, :1364-1373) | covered | – |
| UC029 | node↔node cut | `Pipe<EdgePush>` with the edge deadline `DEAD_PEER` + `EDGE_GRACE` (`Retry.deadline`, §2.1 :477), `Inbox`, `EdgeKind::Stored`, `Progress.edges_down` (:1977); past the deadline a whole re-lease moves the reader or the job fails naming both nodes (§5.6 table :2450) | covered | – |
| UC030 | node↔store cut | `Pipe<StoreRead>`, `StorePut`, `Pipe<BlobFetch>` (peer first, then store, :498), `Retry::STORE` deadline 600 s (§2.1 :476), `Publish.error` (:541-543), `Waits.starved_s` → `Progress` → `fg.edges` (:1720, :2612) | covered | – |
| UC031 | coordinator↔store cut | `Pipe<TableCommit>` with `Retry::STORE` (:476, :506), `NodePublisher` spill with "publish buffer full" pause (:1739-1742), `PublishLink` no deadline (:478) | covered | – |
| UC032 | client relay | `transport/data.rs` (`DIRECT 3 s`, `RELAY_AFTER 1 s`, :107), `dial_through`, `pass_through`, `data_node`, tickets | covered | – |
| UC033 | cancel a queued job | `cancel`, `ProjectHost::cancel`; a job no node holds ends `cancelled` at once (§5.7 step 2, :2491) | covered | – |
| UC034 | cancel right after lease | `Cancel`, `ControlPlane::is_cancelled`, `NodePublisher::end`, `Trigger::Cancelled`, §5.7; tags PUT in parallel with the last manifest (§4.5 :2226) | covered | – |
| UC035 | cancel with worker blocked | `Cancel` (node→worker), `processes.rs`, §5.7 | covered | – |
| UC036 | cancel on 2 nodes, rerun | `CellWriters::due` (at most once per T, §4.2 "When an op file is written" :2137), `write_cells`, `Coverage`, `PartKind::OpFiles` in the cycle's one `Update` (§5.3 step 2.4) | covered | – |
| UC037 | cancel during the last wave | §5.5 step 3, §5.7 step 1 (a fsynced cancel wins over a later `succeeded`, :2490) | covered | – |
| UC038 | cancel in docker/k3s | `launch.rs Mode`, `docker.rs`, `kube.rs`, `Cancel` | covered | – |
| UC039 | cancelled job's node returns | §5.7 step 2 (ends at once when all its nodes are lost, :2491), `Cancel`, `Hello.leases` and "Node rejoin" step 2 (:2466) | covered | – |
| UC040 | `hosts=` and `count` | `plan_placement`, `deal`, `WorkerSpec`, `LeaseSpec.placement` | covered | – |
| UC041 | unplaceable GPU worker fails only with rows | `Planned.work` (None: hit-only job, :1560-1564), `plan_placement`, §5.5 step 5 | covered | – |
| UC042 | fractional `gpu=` | `processes.rs` | covered | – |
| UC043 | admission waits with reason and deadline | `processes.rs`, `wait.rs StartWait`, catalog `workers`, `Progress` | covered | – |
| UC044 | idle process stopped for room | `processes.rs` | covered | – |
| UC045 | warm worker reuse | `pool.rs`, `processes.rs`, `Assign` | covered | – |
| UC046 | idle stop; actor idle | `NodeOptions.worker_idle`, `actor_open`, `ActorOp` | covered | – |
| UC047 | stages on their op's node | `LeaseSpec.stages`/`peers`, `Push`, `Pipe<EdgePush>`, `remote_edge`, `route` and §4.2 "Who writes" (each op's node writes its own op file, :1674, :2136); gates: §9.5 "4 Per hop" pass, §9.4 LJ016 pass (C 900 / D 660) | covered | – |
| UC048 | other store root | `stores`, `nodes.rs`, `plan_placement`, `PlanError::StoreUnseen` (:1446), catalog `stores`/`locations` | covered | – |
| UC049 | hand-started worker, `fg worker stop` | `worker`, `worker_cert`, `stop_worker`, `worker_jobs` | covered | – |
| UC050 | uv env built and checked once | `env.rs`: env check remembered per lock digest (`.fg-ready`, :201, §7.1 :2704) | covered | – |
| UC051 | `docker://` in process mode | `image.rs`, `launch.rs` | covered | – |
| UC052 | same plan in every mode | `launch.rs Mode`, `plan_placement` | covered | – |
| UC053 | env change re-keys ops | py `op_key(op, env)`, `env_packages`, `lock_versions` | covered | – |
| UC054 | env build fails the job | `processes.rs`, `env.rs`, `Publish.error` (env build failure ends the job `failed`, :541-543) | covered | – |
| UC055 | bundle uploaded only on change | `upload_bundle` before `submit`, skipped when the client's on-disk record has the hash (:1811, §3.3 :2029), `submit` (hash only), `LeaseSpec.graph_hash`/`graph`, `Hello.graphs`, disk `graphs/<hash>` | partly | a changed bundle goes in its own `upload_bundle` request, not inside `submit` (:1811, :2029); the case counts 0 extra requests. Unverified: whether the client pipelines it with `submit` on the ordered `Control` stream (`Count(64)`, :502), which would keep the path unchanged |
| UC056 | git state cached on client disk | py `git_state` cached on disk by (path, size, mtime) (§9.1 "Python" :2852; :267) | covered | – |
| UC057 | no token, then the first token | `auth/registry.rs`, `authenticate`, `Hello.token` | covered | – |
| UC058 | org tokens keep orgs apart | `Access`, `Registry`, `Fleet` (each method takes the caller's `Access`, :1354-1360), `register_system` | covered | – |
| UC059 | cert bound to token; revoke | `Registry`, `tls.rs`, `check_peer` | covered | – |
| UC060 | host policy rejects | `PlanError::PolicyRejects{node, host, reason}` (:1435), `PlanError::WorkerTooBig` (:1447), `auth/policy.rs`, `NodeOptions.policy`, `plan_placement` | covered | – |
| UC061 | other org's ids look missing | `authenticate`/`readable`, `call_blob`, `Fetch`, `check_ticket` | covered | – |
| UC062 | TLS everywhere | `tls.rs`, `handshake`, `check_peer` | covered | – |
| UC063 | credentials refreshed | `LeaseSpec.credentials`, `store_credentials`, `auth/sts.rs` | covered | – |
| UC064 | secrets sealed, never logged | `set_secret`, `secrets.rs`, `LeaseSpec.secrets` (sealed to the node, :807-809), worker `secret` answered from the lease, cached per (job, name), no coordinator request (§6.1 :2543, §3.3 :2047), `SecretRevoked` (:1553-1555) | covered | – |
| UC065 | workers lack node credentials | `launch.rs`, `processes.rs`, `Policy` | covered | – |
| UC066 | two projects on one node | `processes.rs`, `LeaseSpec.project`, `BlockCache` with per-project directories (:1270, §4.1 :2094) | covered | – |
| UC067 | two jobs write one table | §5.3, `Committer::commit` (one transaction per cycle, `CommitBatch` §2.3), `LeaseSpec.positions` from the `pos` block (`Catalog::reserve_block`, §4.7 "Counters"), `define_recipe`/`RecipeConflict`; gate: §9.1 :2848 (UC067 → §5.3 step 2), two writers after idle C 1,350 / D 590 against 1,650 / 980 (§8 Q18 :2820) | covered | – |
| UC068 | many clients query | `data_node`, `check_ticket`, `SqlStream`, `sql` (catalog-only tables on the coordinator, §3.3 :2032) | covered | – |
| UC069 | 100 nodes, 1B rows | `Coverage::uncovered`, `partition_leases` keeps each node's previous boundaries (invariant 51, :1614-1618, §5.8 :2501), `LeaseSpec.inputs`, one whole `Lease` (:742-749), `plan_placement` | covered | – |
| UC070 | commit rate, 100 writers | `Pipe<TableCommit>` `Count(1)`, one Lance transaction per cycle (`CommitBatch`, §2.3), pacing by `commit_interval` (§5.3 "When a cycle starts"); §9.1 :2848 (UC070 → §5.3 step 2) | covered | – |
| UC071 | coordinator load at 100 nodes | `Progress` once a second (:1977), append-only `jobs.json` compacted at start (§4.1 :2072) | covered (unverified: coordinator CPU at 100 nodes; the §9.5 step budgets are unmeasured, R5-N7) | – |
| UC072 | queue in submit order | `jobs.json` `JobEntry.submit_order` (:2074), `jobs.rs` | partly | `JobEntry` stores `submit_order` (:2074), but no rule says queued jobs are leased in that order (`jobs.rs` :181, `leases.rs` :184, §5.8 name none) |
| UC073 | `fg wait` exit codes | `ProjectHost::wait`, catalog `jobs.status` (no new status value, §4.7 :2266), §5.7 step 1 (`wait`, `status`, `fg.jobs`, `fg wait` show `running` until `cancelled`, :2490), `fg wait` exit codes (§6.5 :2633), §6.3 | covered | – |
| UC074 | `job.logs(follow=True)` | `fg.logs`, `sql`, `wait`; follow polls `fg.logs` with `time > last seen` (§6.3 :2590, §9.1 "Python" :2852) | covered | – |
| UC075 | `job.progress()` | `Progress` (push once a second), `ControlPlane::progress`, `ProjectHost::progress`, `progress` (in-memory counters, §6.3 :2589) | covered | – |
| UC076 | `fg ui` on a cluster | `fg-ui http.rs`, `Backend::{Local, Cluster}`, `tables/sizes.rs`, data node `sizes`/`storage`/`sample` | covered | – |
| UC077 | `fg graph` on a cluster | `ProjectHost::graph`/`draw` (rows sampled by a data node, one query for all boxes, :1544-1547), `describe`, `graph` (§3.3 :2036) | covered | – |
| UC078 | disk full / ENOSPC | `BlockCache::sweep` and `pin` (priority class for `disk_cache` tables, :1275-1277), `budget.rs`, `batching.rs` ENOSPC text names the disk budget (§7.1 :2704), `Publish.error` (:541-543) | covered | – (settled after this pass: `BlockCache::sweep` pauses a spill at `FG_DISK_CACHE`, a real ENOSPC fails the job with the OS text through `Publish.error`, and envs and images go only under 10% free, if. §2.3 `BlockCache`) |
| UC079 | worker OOM-killed | `batching.rs`, `launch.rs`, py `Worker` | covered | – |
| UC080 | worker crash and restart | `pool.rs`, `processes.rs`, `Retry` | covered | – |
| UC081 | client dies | `ProjectHost::own`, `fail_orphans` (:1505-1509, §5.5 step 7), `jobs.json` (`JobEntry`, §4.1) | covered | – |
| UC082 | client dies with actor calls | `ActorOp`, `ActorLink`, `Publish` | covered | – |
| UC083 | node on another version | `version.rs`, `update`, `Fleet` | covered | – |
| UC084 | protocol version skew | `Hello.protocol` (a mismatch gets one `Error` naming both versions; only `update` is served, §3.2 :1947) | covered | – |

### 1.5 `latency-jobs.md` (LJ001–LJ063)

Totals: 58 covered, 5 partly (LJ003, LJ004, LJ009, LJ023, LJ040), 0 missing (63 rows; before: the line said 28 covered, 35 partly, while the rows held 29 covered, 34 partly). Checked against the current interfaces.md (2026-11-25, body §1-§9). Path rules now: no transaction file is written (if. §2.3 `Committer::commit`, R7-N4); one Lance transaction per table per cycle (if. §5.3 step 2.4); a commit is the data PUT, then the manifest, and one step when it has no data file (if. §5.3 step 4); tags are PUT in parallel with the last manifest (if. §4.5). Allowed times are gate × 1.2 rounded up to a whole round trip of the shortest link on the path, 20 ms at D when a CS step is on it (if. §9.5 "Allowed time", "D rounding"); the verdicts cited in the rows are those of if. §9.4 and §9.5. 21 covered rows carry an "unverified" note: an open assumption or an unmeasured budget in if., or a time that if. does not give and the case file derives.

| ID | Title | Interface items | Status | Missing |
|---|---|---|---|---|
| LJ001 | boot, first row | `submit`, `ProjectHost::plan` → `Planned`, `Coverage::uncovered`, `Lease`/`LeaseSpec.inputs`, `LeaseSpec.caches` (`CacheHead.tail`, `IndexPages`), `Tables::open`, `OpCache::probe`, `Pipe<StoreRead>`, `Pipe<WorkerBatch>` | covered (unverified: the A verdict rests on unmeasured CPU budgets, if. §9.5 "Framework CPU", R5-N7) | – (if. §9.5 row "1 Boot, first row": C 150-300 ≤ 750, D 150-320 ≤ 900, warm and after idle; the lease goes as `Chunk` frames, ½ RTT after idle, if. §2.2 `LeaseSpec` doc) |
| LJ002 | boot, done | LJ001 + `Publish.lease_done`, `Part.inline`, `PartKind::Append`/`OpFiles` (one `Update` per table per cycle, if. §5.3 step 2.4), §5.2 step 6, `Pipe<TableCommit>`, `Committer::commit`, `HeadsHandler`, §5.5 step 4, `Tables::tag_put`, `Publisher::settle`, `CatalogTx`, `JobDone`, §5.5 step 7 | covered (unverified: A CPU budgets, R5-N7) | – (if. §9.5 row "1 Boot, done": C 600-750 ≤ 1,650, D 340-510 ≤ 980; `fg.calls` rows ride the outputs' cycle, not a dependent part, except a call's end record, if. §9.1 "Python") |
| LJ003 | cold worker | `processes.rs` (workers start when the lease arrives, ∥ the input read, if. §9.1 case list "LJ003"), warm workers kept (if. §7.3 `N/node/leases.rs` row), `env.rs` (`.fg-ready`, if. §7.1) | partly | the worker start W itself stays on the path: the boot gate misses when W > ≈ 600 ms at C / 750 ms at D (allowed 750 / 900, if. §9.5; latency-jobs LJ003: "for the first job of a day this case stays open") |
| LJ004 | new script, cold node | `upload_bundle` before `submit`, `submit` by bundle hash (if. §2.7 `Backend`, §3.3), `LeaseSpec.graph_hash`/`graph`, `Hello.graphs`, disk `graphs/<hash>` (if. §4.1) | partly | `upload_bundle` runs "before submit" (if. §2.7), not stated as a background upload at `fg.project()`; how a cold node gets the bundle bytes (by hash from the store ∥ the input read, latency-jobs LJ004 fix (b)) is not stated; unverified: whether a new 2 MB bundle stays off the `p.run` path |
| LJ005 | 1 row into 1B rows | LJ001/LJ002 items; `OpCache::probe` rules (segments in parallel, deletion vectors only where a row was found, if. §2.3 `OpCache::probe` doc); manifest bound (if. §4.2 "Manifest bound") | covered | – (if. §9.4 row LJ005: C 1,200-1,350 ≤ 1,650, D 420-590 ≤ 980 after idle) |
| LJ006 | rerun, nothing new | `Planned.work = None`, `Maintenance::Records` on `calls_recent` (if. §5.5 step 5, §4.6), `Tables::tag_put`, `HeadsHandler`, `CatalogTx`, §5.5 step 7 | covered (unverified: A CPU budgets, R5-N7; B conditional on moto timing, if. §9.5 "Bench store", R9-N9) | – (if. §9.5 row "2 Rerun": C 300 ≤ 600, D 170 ≤ 280) |
| LJ007 | rerun, 1B rows, 100 nodes | as LJ006, `Coverage::uncovered` (maintained uncovered set, O(uncovered), if. §2.3 `Coverage`) | covered | – |
| LJ008 | pinned external rerun | `TableKind::External`, `sql/external.rs`, `normalized_sql`, `Identities` | covered | – |
| LJ009 | unpinned external rerun | `ProjectHost::plan`, `Tables::tag_put`, `FragKey::Path` (if. §2.3 `Coverage`), `PlanError::ExternalUnversioned` (if. §2.4) | partly | no rule that the snapshot check runs ∥ the tag PUTs (latency-jobs LJ009 fix), and no warning text for an unpinned directory; a 100k-file Parquet listing (≈ 15 s at C) still misses (latency-jobs LJ009) |
| LJ010 | `keep=` rerun | `ProjectHost::plan`, catalog `kept` and `fg.ops.keeps` (`kept_calls` deleted, if. §2.2 "Graph types", §4.7), `Coverage::record`, `CatalogTx::record_coverage` | covered | – |
| LJ011 | S4 planning | `Coverage::uncovered`, `ProjectHost::plan`, `Lease` | covered (unverified: planning CPU budget 80 µs, if. §9.5 "Framework CPU", R5-N7) | – |
| LJ012 | `append` alone | `Backend.append`, client→coordinator `append` with rows inline (if. §3.3), `ProjectHost::edit`, `write_edit` | covered | – (if. §9.2; §9.4 row "Edits": C 450 (cold page 600) ≤ 750, D 190 (210) ≤ 320) |
| LJ013 | 1k rows into 1M | LJ001/LJ002 items, `BlockCache`; probe pages through `Pipe<StoreRead>` (if. §2.1, text after the links table); `IndexPages` at join and beside each lease (if. §4.2 "Indexes") | covered | – (if. §9.5 rows "3 1,000 new rows": first C 150-600 ≤ 1,050, D 150-660 ≤ 1,050; done C ≤ 1,650 ≤ 1,800, D ≤ 930 ≤ 1,240) |
| LJ014 | 1k rows into 1B | `OpCache::probe` (small first batch, segments in parallel, whole segment past pages / 8), `IndexPages`, probe pages through `Pipe<StoreRead>` (if. §2.1), `merge(k)` tiers ≤ 8 live segments (if. §2.3 `OpCache::index_delta`) | covered (unverified: if. gives no LJ014 time; latency-jobs LJ014 derives first C 450 / D 490, done C 900 / D 680 from these rules) | – |
| LJ015 | cells over 256 KB | `write_cells`, `Pipe<StorePut>`, `Part.files`, `NodePublisher`, `InputHead.rows` (rows in the lease) | covered | – (if. §8 Q15; §9.4 row LJ015: C 1,350 ≤ 1,800, D 1,190 ≤ 1,240 after idle) |
| LJ016 | 3 ops on 3 nodes | `LeaseSpec.peers`, `Push`, `Pipe<EdgePush>`, `remote_edge`, `Inbox`, `Ack`, `Part.inline`, `route` (if. §4.2 "Who writes"), trigger rule (c) (if. §5.3) | covered (unverified: A CPU budgets, R5-N7) | – (if. §9.4 row LJ016: C 900 ≤ 1,800, D 660 ≤ 1,220; hop 75 ≤ 150, §9.5 row "4 Per hop") |
| LJ017 | ordered reader, 2 writers | `Push`, `Inbox`, `LiveLog::order`, `EdgeKind::Stored`, `LeaseSpec.positions`, `PlanError::EndlessWriterFirst` (if. §2.4) | covered | – |
| LJ018 | 1M rows, 1 node | `Pipe<StoreRead>`/`read_ahead`, `Pipe<WorkerBatch>`, `CellWriters::due`, `Pipe<StorePut>`, `Trigger::FragmentClosed` | covered (unverified: the fixed cost C 1,050 ≤ 1,800 is the first version's figure, not rechecked) | – (steady rate: if. §9.5 row "5 Steady throughput", pass) |
| LJ019 | 1M rows, 3 nodes | `partition_leases` (if. §2.5, §5.8), `LeaseSpec.partitions`/`fragments`, §5.3 step 1 | covered | – |
| LJ020 | 1B rows, 100 nodes | `Pipe<TableCommit>`, §5.3 step 7, cycle pacing by `commit_interval` (if. §5.3 "When a cycle starts", K-PACING), `OpCache::index_delta` with `merge(k)` tiers ≤ 8 segments, base files and compaction rules 1-4 (if. §4.2) | covered (unverified: entry bytes per base file ≈ 111 B, if. §4.2 "Manifest bound"; the coordinator disk's ≥ 20k reads/s for the id check, if. §4.2 "Throughput of the id check") | – (balance 9,150 → ≈ 9,590 s within its gate, if. §4.2 "Fragments"; compaction ≈ 51 requests/s off the path, if. §9.6 "base files closed at T") |
| LJ021 | three 2 GB files | `Blobs::put_file` (rename or hard link on a local store), `Blobs::put_pack`, `Pipe<StorePut>` (one PUT ≤ 16 MiB, else `CreateMultipart`, 16 MiB parts, `Complete`), `Part.pack`, `DependsOn::BlobPack`, §5.4 | covered | – (if. §2.1 "Ramp after idle", case H: 6.0 s warm, + 0.6 s after idle ≤ 9.75 s) |
| LJ022 | 2 GB peer read | `Pipe<BlobFetch>` (striped over k bulk connections, k_open for the ramp), `Fetch`/`Blob`, `Push` | covered | – (if. §2.1 "Ramp after idle"; §9.4 row LJ022: C 2,280 ≤ 2,700 after idle) |
| LJ023 | 100k-file upload | `Backend.put_blob`, data node `has_blob`/`put_blob` (kept, if. §3.3 "Client → data node"), `Pipe<Upload>` (many small files joined into one chunk, striped, if. §2.1 links table) | partly | no batched `has_blobs` (only the per-blob `has_blob` is kept, if. §3.3); no client-side hash cache of file values by size and mtime (`path_hash` has none, if. §2.7 `cache/keys.py`); unverified: path time against 4.8 s |
| LJ024 | 100k blobs out | `Blobs::put_pack`, `NodePublisher` (`Trigger::BlobPack`: a `blobs.lance` part goes at once, alone, if. §2.6), `DependsOn::BlobPack`, §5.3 trigger (d), §5.4 | covered (unverified: if. gives no LJ024 time) | – (no per-cycle `Merge`; the `blobs.lance` cycle starts on arrival and dependent parts wait one CS step, if. §5.3 (d), §5.4) |
| LJ025 | 100k blobs in | `Blobs::locate` (location cache, `hash_idx` probe), `Blobs::fetch`, `Pipe<BlobFetch>`, `Pipe<StoreRead>`, `BlockCache::read_ahead`; packs over 16 prefixes (if. §4.4) | covered (unverified: passes only under an open assumption, R9-N10: S3, R2 and GCS reach 16 × 5,500 GET/s once they split the 16 prefixes, if. §9.4 row LJ025, §4.4 "Scattered reads") | – |
| LJ026 | S1 at C | `Publish`, `Part.inline`, `Part.pack`, `DependsOn::BlobPack`, `PartKind::Append` (`FragmentRef::Job`), `Pipe<TableCommit>`, §5.3 trigger (d), §5.5 step 4, `Tables::tag_put` ∥ last manifest (if. §4.5), `Publisher::settle`, `CatalogTx`, `JobDone` | covered | – (if. §9.5 row "6 Speech job": C U + 600 ≤ U + 1,200; U + 750 if blob C rode the last publish) |
| LJ027 | S1 at D | as LJ026 (no txn file, if. §2.3 `Committer::commit`) | covered | – (if. §9.5 row "6 Speech job": D U + 340 ≤ U + 1,200) |
| LJ028 | S1 at A, B | as LJ026 | covered (unverified: A rests on unmeasured CPU budgets, R5-N7; B is conditional on moto taking ≤ 5 ms per store step, R9-N9, if. §9.5 "Bench store") | – (if. §9.5 row "6 Speech job": A U + 1.9 ms, B U + 195 ms ≤ U + 1.2 s) |
| LJ029 | S1 on 3 nodes | `Push` with `RowKind::Blobs` batches (blobs ≤ 1 MiB on the edge stream, if. §3.1 "Blobs on edges"), `Pipe<EdgePush>`, `Pipe<BlobFetch>`, `Fetch` | covered | – (if. §3.1 "Blobs on edges": each hop ½ (75 ≤ 150); job C U + 750, D U + 490) |
| LJ030 | S1 on 100 nodes | as LJ020/LJ026 | covered (unverified: if. has no 100-node S1 row; it follows from §9.5 row 6 and the LJ020 rules) | – |
| LJ031 | S1 + GROUP BY view | `ViewShape::SetBased`, `SqlEngine::sql_over`, `DependsOn::Rows` (met by the committed prefix, if. §5.4), §5.4 dependency rule | covered (unverified: if. has no LJ031 row; derived: §9.5 row 6 C U + 600 + one CS step for the dependent view, §5.4 = U + 750 ≤ U + 1,200) | – |
| LJ032 | S4 start to last score | `Lease`, `Pipe<BlobFetch>`/`Pipe<StoreRead>`, `Pipe<WorkerBatch>`, warm workers | covered | – (if. §9.5 row "7 TTS on one 5090") |
| LJ033 | S4 dependent waves | `DependsOn::Rows` (met by the committed prefix), cursor-bearing parts (if. §5.2 step 6), §5.4 dependency rule, `Committer::commit` | covered | – (if. §9.5 row "7 TTS on one 5090": framework ≈ 2.2 s, pass) |
| LJ034 | S2 new writer | `TableSource::Writers`, `WritersOp`, `Catalog::reserve_block` (was `reserve_positions`, if. §7.2), `LeaseSpec.positions`, `Push` | covered (unverified: C 975 ≤ 1,800 warm is the first version's figure) | – (after idle at most LJ035's two-writer path, C 1,350 / D 590, if. §8 Q18) |
| LJ035 | S2 two writers at once | §5.3 step 1, `PartKind::Append`; one `Update` per table per cycle, one version (if. §5.3 step 2.4, `CommitBatch` §2.3) | covered | – (if. §8 Q18 last item: after idle C 1,350 ≤ 1,650, D 590 ≤ 980) |
| LJ036 | S6 refresh slice + keep | `JobPlan.refresh`/`slices`, `merged_with_old`, `PartKind::OpFiles` (replaced fields tombstoned, if. §5.3 step 2.3), `DeleteRows::Keys` for the cache's `__fg_key IN` (if. §2.3, §4.3 "Deletes"), `DeleteRows::Job`, `PartKind::Delete` | covered | – |
| LJ037 | S6 refresh a blob op | LJ036 + `DependsOn::BlobPack`; every field set of a cycle in one transaction (`fields_modified`, if. §5.3 step 2.3-2.4); the tag names head + 1 (if. §4.5) | covered | – |
| LJ038 | S6 hits reuse | `OpCache::probe` (`Probe.values`), `OpCache::entries`, `write_fragment` | covered | – |
| LJ039 | cancel, 1 node | §5.7, `Cancel`, `Publish.lease_done`, `Publisher::settle`, `CatalogTx` | covered | – (gate is the derived floor, latency-jobs LJ039; if. §8 Q18) |
| LJ040 | cancel, 100 nodes | as LJ039; final publish as `Chunk` frames (if. §3.1 "Chunks"), ≤ 64 inline parts and ≤ 4 MiB (if. §3.2 `Publish`); cancel deadline 30 s then fence (if. §5.7 step 5) | partly | after idle at C, 1,500-1,800 misses the allowance of 1,050 by 1.43-1.71× (A, B likewise); if. §8 Q18 now records it as a limit with no fix inside the rules (the re-derived gate was withdrawn; slicing still gives C 1,350). Warm C 600 / D 340 ≤ 1,050 / 560 and after idle D 460-500 ≤ 560 pass (if. §9.4 row LJ040) |
| LJ041 | node lost | §5.6, `check_generation`, `partition_leases`, `Inbox`, `DEAD_PEER` | covered | – |
| LJ042 | `resume=` feeder lost | `last_resume`, `drop_after`, `DeleteRows::Pos` (was `CallAfter`, if. §2.3), `Pipe<BlobFetch>` | covered | – (fetch rate as LJ022, which passes) |
| LJ043 | coordinator restart | §5.6, `Publisher::recover`, `fg.publishes`/`fg.ranges`, `Pipe<PublishLink>` | covered | – |
| LJ044 | follow reacts to an edit | client→coordinator edit (if. §9.2), `Committed` (`rows`, `fragments` delta, after the commit), `JobPlan.follow`, `Trigger::Idle` | covered | – (if. §9.4 row LJ044: C 825 ≤ 1,350, D 305 ≤ 500, warm and after idle) |
| LJ045 | followed set-based view | LJ044 + `Kind::Settled` (`RowKind`), `Trigger::Idle`, §5.4 | covered (unverified: if. has no LJ045 row; latency-jobs LJ045 derives C 975 / D 325 with the idle flush against 1,300 / 433) | – |
| LJ046 | actor call, warm | `ActorLink.call`, data node `actor_call`, `Pipe<ActorCall>`, `NodePublisher` | covered | – |
| LJ047 | actor call, `resume=` | `ActorOp`, `ControlPlane::publish`, `PublishAck`/`Published` (reply after the `Published` ack, if. §2.6 `execution/actor.rs`), `NodePublisher::flush` (US057) | covered | – |
| LJ048 | actor first call | `actor_open` (a notify; may carry the first call through the relay, if. §3.3), `data_node`, relay, `transport/data.rs` (`RELAY_AFTER` 1 s) | covered (unverified: if. gives no LJ048 time; latency-jobs LJ048 derives C 450 / D 320 for the relayed first call against 600 / 400) | – |
| LJ049 | 1,000 actor calls | `ActorLink`, `Pipe<ActorCall>` (`Bytes{floor: CONTROL_FLOOR}`, if. §2.1 links table) | covered (unverified: if. gives no LJ049 rate) | – |
| LJ050 | relay call | `server.rs` relay, `pass_through` | covered | – |
| LJ051 | update, 1M rows | client→coordinator `update` (if. §3.3), `ProjectHost::edit`, `write_edit`/`Edit::Update`, `PartKind::Update` (deletion file ∥ data file, one version, if. §4.2 "Editable tables") | covered | – (if. §9.2: C 450-600 ≤ 1,200, D 190-210 ≤ 450) |
| LJ052 | delete, 1B rows | client→coordinator `delete`, `DeleteRows::Ids`, `resolve_deletes`, `FragmentDeletes`, `PartKind::Delete`; deletion files, `_id` pages and `IdFilter`s pinned on the coordinator's disk (if. §4.1 "Coordinator disk") | covered | – (if. §9.4 row LJ052: warm C 450 / D 190; after idle C 1,050 ≤ 1,050 (at the allowance), D 270 ≤ 340) |
| LJ053 | `fg.jobs` | client→coordinator catalog `sql` | covered | – |
| LJ054 | `p.sql` on a project table | `SqlEngine::sql`, `Tables::open`, full `Committed` notices to nodes serving SQL (if. §2.2 `Committed`), `head` (if. §3.3), `Pipe<SqlStream>` | covered (unverified: if. gives no LJ054 time; latency-jobs LJ054 derives C 300 / D 320 with the pushed head against 600 / 600) | – |
| LJ055 | point lookup, 1B rows | `by_ids` on a data node, `IndexPages`, file tails prefetched (if. §9.3 rule 3), `BlockCache` | covered | – (if. §9.4 row LJ055: cold C 450 / D 490 ≤ 600) |
| LJ056 | full scan, 1B rows | `scan`, `sql/provider.rs` through `Pipe<StoreRead>` (if. §2.1, text after the links table), `BlockCache::read_ahead` | covered (unverified: if. gives no LJ056 time; latency-jobs LJ056 derives 6.85 s C / 6.89 s D ≤ 10.35 s; the per-prefix 5,500 GET/s cap is an unverified figure, R9-N2) | – |
| LJ057 | `FOR VERSION AS OF` job | data node map from `Committed.job`, else `head{at: Job}` (if. §3.3), job refs by `table_versions` (if. §5.4 "Job refs"), coordinator's pinned `manifests/` copy (if. §4.1); never by tag (if. §4.5 "Readers of tags") | covered | – (if. §9.4 row LJ057: C 300-450 / D 320-470 ≤ 600) |
| LJ058 | 100 MB result | `Pipe<SqlStream>` `Bytes{floor: 8 MiB, cap: MAX}`, striped, k_open data connections (if. §2.1) | covered | – (if. §2.1 "Ramp after idle"; §9.4 row LJ058: C 675 ≤ 750) |
| LJ059 | `fg.edges` | `Fleet`, `register_system`, catalog `sql` | covered (unverified: 300 ≤ 300 is the first version's figure) | – |
| LJ060 | gc, 1,000 versions | `gc::collect` with `table_versions.files` (if. §2.3 `collect`, §4.7) | covered (unverified: if. gives no LJ060 time; latency-jobs LJ060 gives C 450 / D 190 against 600 / 280) | – |
| LJ061 | gc during a job | `gc::collect`, `Publisher::live_files` (files of queued, in-flight or uncommitted parts), head files spared (if. §2.3 `collect`) | covered | – |
| LJ062 | S3 checkpoint | `Pipe<StorePut>`, `Part.pack`, `DependsOn::BlobPack`, §5.4, `Push`, `Pipe<BlobFetch>` | covered | – (fetch rate as LJ022, which passes) |
| LJ063 | S5 loop round | `Push`, `Committed`, committed-only readers hold pushed rows until the covering `Committed` (if. §5.4), `Trigger::ReaderWaits` | covered | – |

### 1.6 `latency-throughput.md` (LT001–LT061)

Totals: 57 covered, 4 partly (LT005, LT051, LT052, LT059), 0 missing (61 rows; before: 24 covered, 36 partly, 1 missing, LT057). Checked against the current interfaces.md (2026-11-25, body §1-§9); 10 covered rows carry an "unverified" note (per-prefix store rates R9-N2, R9-N10; CPU budgets R5-N7; times if. does not give). (The file's title says LT001–LT060; `### LT061` exists.)

| ID | Title | Interface items | Status | Missing |
|---|---|---|---|---|
| LT001 | narrow-row read-ahead | `Pipe<StoreRead>` `Window::Bytes{floor: 0, cap: MAX}` (window per RTT, if. §2.1 `Window`), `BlockCache::read_ahead`, `LeaseSpec.inputs`/`InputHead` | covered | – (steady: if. §9.5 row "5 Steady throughput"; start ramps within 4 RTT, LT003) |
| LT002 | wide-row read-ahead | `Pipe<StoreRead>` (adjacent ranges joined up to 16 MiB), `BlockCache::read_ahead` with 16 MiB blocks (K-BLOCK, if. §2.1 text after the links table, §4.1 "Node disk cache"); no fragment byte cap (if. §4.2 "Fragments") | covered | – |
| LT003 | Pipe/TCP ramp | `Pipe::new`, `PipeOpts.start` (last window per (peer, link kind)), `Window::Bytes` (rate per RTT), k_open bulk connections (if. §2.1 "Ramp after idle"), `check.rs` prints the socket and link values (if. §2.1 "Sockets"; no sysctl, FRI 45) | covered | – |
| LT004 | trickle append, follow | client→coordinator `append` (if. §3.3, §9.2), `ProjectHost::edit`, `write_edit`, `Publisher`, `Committed.rows` (rows ≤ 256 KB inline, LT004, if. §2.2), `Trigger::Idle` | covered | – (path as LJ044: C 825 ≤ 1,350, D 305 ≤ 500, if. §9.4 row LJ044; the node needs no GET of the row) |
| LT005 | warm probes | `OpCache::probe`, `BlockCache` | partly | no membership filter: LT005's bloom filter is dropped (if. §2.3 `OpCache::index_delta` doc; risks-lance R15), so random probes of new keys over a 1B-entry cache at 1M el/s stay bound by local disk IOPS (latency-throughput LT005) |
| LT006 | cold probes | `OpCache::probe` (whole segment read when probes exceed its pages / 8, if. §2.3), `CacheHead.tail`, `IndexPages` | covered | – |
| LT007 | cache tail once per lease | `CacheHead.unindexed`/`tail` (tail keys ride the lease, if. §9.5 "Rows in the lease"), `OpCache::probe`, 65,536 delta rule | covered | – |
| LT008 | index deltas at 100M/s | `OpCache::index_delta` (during the job, every unindexed fragment at once, `merge(k)` tiers ≤ 8 segments), §4.3 "Index" (also when a follow job goes idle) | covered | – |
| LT009 | small blobs from peer | `Pipe<BlobFetch>`, `Blobs::fetch`, `BLOB_CHUNK` | covered | – |
| LT010 | small blobs from store, 10k/s | `Pipe<BlobFetch>` (blobs of one pack joined into one range ≤ `BLOB_CHUNK`, next 2 batches read ahead), `Pipe<StoreRead>`; `READ_MIN` deleted (if. §4.4 "Size constants", §7.3) | covered | – |
| LT011 | 300 MB video blobs | `Pipe<BlobFetch>` (window per RTT, striped), `BLOB_CHUNK`; `READ_BYTES` deleted (if. §4.4 "Size constants") | covered | – |
| LT012 | 2 GB checkpoint, peer vs store | `Pipe<BlobFetch>` (striped, k_open ramp, if. §2.1 "Ramp after idle"), `BLOB_CHUNK`; `READ_BYTES` deleted | covered (unverified: if. gives no LT012 verdict; derived: the LJ022 path, C 2,280 after idle, if. §9.4 row LJ022, is 70% of the 1.6 s link time, against the 62.5% that if. §9.5 row 5 allows for steady throughput) | – |
| LT013 | random small blobs, 100 nodes | `Pipe<BlobFetch>` (pack-range joining), `StoreRead` per-prefix cap 5,500 GET/s, packs over 16 prefixes (if. §2.1 links table, §4.4) | covered (unverified: the per-prefix rates, R9-N2, and the 16-prefix split, R9-N10, if. §4.4 "Scattered reads") | – |
| LT014 | narrow edge | `Pipe<EdgePush>` floor `STORED_WINDOW`, `Push`, `Ack` per MiB, striped (if. §2.1 links table) | covered | – |
| LT015 | 1 GB/s edge at 150 ms | `Pipe<EdgePush>` striped over k = ⌈BW_p × rtt / 3 MiB⌉ bulk connections (48 at 1 GB/s, 150 ms), `check.rs` (if. §2.1 "Bulk connections", "Sockets") | covered | – |
| LT016 | slow consumer, stored edge | `EdgeKind::Stored`, edge spill, `Budget`, `Ack` after dequeue or spill write (if. §2.1 `EdgePush` row), `LiveLog::committed` evicts covered segments (if. §2.4) | covered | – |
| LT017 | slow consumer, `store=False` edge | `EdgeKind::Bounded` (`Bytes{floor: 4 batches, cap: share}`, grown to 2·r·s·L), `PipeBudget` share (if. §2.1) | covered | – |
| LT018 | ordered reader, many writers | `LiveLog`, `ReadOrder`, `LiveLog::committed` (LT018, if. §2.4) | covered | – |
| LT019 | fan-in 99→1 | `Pipe<EdgePush>`, `PipeBudget` (node's share of 2·BW·L, BW from the link speed, if. §2.1 `Window`, `PipeBudget`) | covered | – |
| LT020 | fan-out `by=` 1→100 | `Pipe<EdgePush>`, `Push`, `BY_BUCKETS`; `by=` sub-batches joined up to 1 MiB or 1 ms (if. §9.1 "Stage loop") | covered | – |
| LT021 | all-to-all `by=` | `Pipe<EdgePush>`; the pipes of one peer pair share its bulk connections and `PipeBudget` share (if. §2.1 "Ordered streams", `EdgePush` row) | covered | – |
| LT022 | cells pushed to owner | `Push`/`Pipe<EdgePush>`, `CellWriters::add`, `RowKind::Cells`, §4.2 "Who writes" | covered | – |
| LT023 | link drop, full window | `Pipe::unacked`, `PipeSend::send` same key, `Retry{attempts: None}`, `Inbox`; unacked batches kept as references into the sender's spill, start window remembered per peer (`PipeOpts.start`) (if. §2.1) | covered | – |
| LT024 | node runtime CPU at 1M/s | `run_stage`, `Pipe<WorkerBatch>` `Count(n)`; per-batch Arrow work spread over cores with `spawn_blocking` (if. §9.1 "Stage loop") | covered (unverified: node budget ≤ 30 µs per batch + 0.2 µs per row is unmeasured, if. §9.5 row 5, R5-N7) | – |
| LT025 | Python per-row overhead | `Pipe<WorkerBatch>`, `SHM_MIN_BYTES`, py `Worker` | covered | – |
| LT026 | slow op, 1 s/row | `Pipe<WorkerBatch>` `Count(n)`, n = ⌈2 × rate × T_batch⌉ ≥ 2 (if. §2.1 links table); chunks of ≥ `concurrency` rows, 2 × r × T rows in flight (if. §9.1 "Stage loop"), `batch_rows` | covered | – |
| LT027 | TTS on a 5090 | `Pipe<WorkerBatch>`, `NodePublisher`, `Publisher` | covered | – (if. §9.5 row "7 TTS on one 5090") |
| LT028 | GPU op, blobs at 170 ms | `Pipe<BlobFetch>` (read ahead for the next 2 queued batches), `WorkerPool::fetch_blobs`, `Count(n)`; prefetch of blobs for queued batches (if. §9.1 "Stage loop") | covered | – |
| LT029 | small elements on a GPU | `batching.rs` (dynamic batching; keeps `count × concurrency` in flight and prepares the next batch without sending it, if. §7.1), `Pipe<WorkerBatch>` | covered (unverified: the case's 2× in-flight fix is withdrawn, if. §7.1 `batching.rs` row; the case's Expected, batches near 256 and an input-bound GPU, does not depend on it) | – |
| LT030 | OOM splits | `batching.rs` | covered | – |
| LT031 | bisection at 1% failures | `run_stage` retries, `batching.rs`; a failed batch is bisected down to the failing row (if. §9.1 "Stage loop", invariant I9) | covered | – |
| LT032 | second epoch from spill | `LiveLog`, `LiveLog::committed` (LT032, if. §2.4), `BlockCache::read_ahead` | covered | – |
| LT033 | commit cycles per table | `Pipe<TableCommit>` `Count(1)`, `HeadsHandler`, `Committer::commit`; cycles paced by `commit_interval` unless something waits (if. §5.3 "When a cycle starts", K-PACING) | covered | – |
| LT034 | manifest growth | `Committer`, `Head`; manifest ≤ 448,880 B at rest (if. §4.2 "Manifest bound", §9.3 rule 2); inline bytes and manifests ≤ 20% of the coordinator's link (if. §5.2 step 6); pacing (if. §9.1 case list "LT034") | covered | – |
| LT035 | 100 writers, one table | `Publish`, `Publisher`, `Pipe<TableCommit>`, `StorePut` | covered | – |
| LT036 | 100 × 1M el/s, one table | `FRAGMENT_ROWS` = 2^21 (clamp, if. §4.2 "Fragments"), base files closed by T and compaction rule 1 (if. §4.2), `Publisher` pacing, `StorePut` per-prefix cap 3,500 req/s (if. §2.1 links table) | covered (unverified: the per-prefix PUT rate, R9-N2; the manifest while 100 producers append is ≈ 1.26 MB, if. §4.2 "Manifest bound") | – |
| LT037 | inline parts through coordinator | inline limit 64 parts, ≤ 4 MiB per publish (if. §3.1 "Inline publish parts"), inline budget 20% of the coordinator's link, `PublishAck.budget_full` (if. §2.2, §5.2 step 6) | covered | – |
| LT038 | slowly filled fragments | `CellWriters::due` (once per T = max(`commit_interval`, 10 × last write), if. §4.2 "When an op file is written"), `PartKind::OpFiles`, `StorePut` | covered | – |
| LT039 | slow-op durability | `NodePublisher::trigger`, `Trigger::SlowRow` (LT039, if. §2.6), `OpCache::entries` | covered | – |
| LT040 | 1,000 small tables | inline parts, `Pipe<TableCommit>` per table | covered | – |
| LT041 | coordinator→store requests | `Publisher`, `Committer` (no txn file: −1 request per commit, if. §9.6) | covered | – (pacing as LT033) |
| LT042 | coordinator messages at 100 nodes | `Progress`, `Publish`/`Published`, `Committed` (header only to the job's other nodes; egress bound, if. §2.2 `Committed`, §5.3 step 6) | covered | – |
| LT043 | many short jobs | `ProjectHost::plan`, `Tables::head`, `LeaseSpec.graph_hash` | covered (unverified: the planning CPU budget, 80 µs, is unmeasured, if. §9.5 "Framework CPU", R5-N7) | – |
| LT044 | progress messages | `ControlPlane::progress`, `Progress` (push on the node uplink stream, once a second, if. §3.2) | covered | – |
| LT045 | lease size, slow start | `LeaseSpec.inputs` (filtered manifest, zstd), `Lease` (one message as `Chunk` frames over the m = 19 path connections: ½ RTT after idle up to 256 KiB, if. §2.2 `LeaseSpec` doc, §3.1 "Chunks", §9.3 rule 1), `check.rs` | covered | – (no kernel setting, if. §2.1 "Sockets") |
| LT046 | `fg.calls` volume | `NodePublisher`, `StorePut`, `Publisher` | covered | – |
| LT047 | `fg.errors` volume | as LT046 | covered | – |
| LT048 | `fg.logs` volume | as LT046, `StorePut` multipart | covered | – |
| LT049 | OS disk full while spilling | `Budget`, `BlockCache::sweep` (ENOSPC counts as budget full, writers pause, if. §2.3 `BlockCache`), `Ack` | covered | – |
| LT050 | S3 PUT throttling | `StorePut` (16 MiB parts, per-prefix cap 3,500 req/s; node-written base, cell and pack files go through it; Lance's own writer only for compaction and index segments, with 8 MiB parts, if. §2.1 links table, "Lance's own writers"), `FRAGMENT_ROWS` | covered (unverified: the per-prefix PUT rate, R9-N2) | – |
| LT051 | SlowDown, one retry layer | `Retry`, `Window::Bytes` halves on 503/429 (if. §2.1 `Window`), one retry layer: lower layers at 0 retries (if. §2.1 "`Retry` rules") | partly | Lance's reader keeps its hard-coded 3 retries inside one `StoreRead` attempt (`do_with_retry`, not configurable; "accepted", if. §2.1 "`Retry` rules"), so Lance reads keep a second retry layer |
| LT052 | slow store, 300 MB/s producer | `Pipe<StorePut>` window; per-process `UPLOAD_BYTES` deleted (if. §4.4 "Size constants", §7.3) | partly | no named per-node bound on blob bytes waiting for their pack PUT: the `StorePut` window bounds only bytes in flight (if. §2.1); unverified: whether `Pipe::push` back-pressure reaches the producing worker's `put_blob` |
| LT053 | 2 GB checkpoint PUT | `Blobs::put_file` streams through `Pipe<StorePut>` (if. §2.3 `Blobs`), multipart with 16 MiB parts, k parts in flight (if. §2.1 links table, "Ramp after idle") | covered (unverified: if. gives no LT053 time; by the §2.1 ramp formula at 170 ms ≈ 1.94 s warm and ≈ 2.45 s after idle, ≈ 79% of the link) | – |
| LT054 | 100 readers, one table | `Pipe<StoreRead>` (adjacent ranges of one object joined up to 16 MiB), `BlockCache` 16 MiB blocks (if. §2.1) | covered | – |
| LT055 | 150/170/20 steady stream | `Pipe<StoreRead>`, `StorePut`, `Pipe<PublishLink>`, `Pipe<TableCommit>`, `Pipe<WorkerBatch>` | covered | – (if. §9.5 row "5 Steady throughput") |
| LT056 | 0.2 ms, CPU-bound | `Window::Bytes`, `run_stage` | covered (unverified: A CPU budgets, R5-N7) | – |
| LT057 | actor calls, 10k/s at 150 ms | `ActorLink`, `Pipe<ActorCall>` (`Bytes{floor: CONTROL_FLOOR, cap: MAX}`, LT057, if. §2.1 links table) | covered (unverified: if. gives no LT057 rate; 1,500 calls in flight fit the 16 MiB floor when calls are ≤ ≈ 11 KB) | – |
| LT058 | 1→N across nodes | `Yield`, `Pipe<EdgePush>`, `Push` | covered | – |
| LT059 | loop with a 2 GB checkpoint | `Pipe<BlobFetch>`, `Blobs::put_file`/`put_pack`, `Pipe<StorePut>` | partly | as LT052 (no per-node bound on pending pack bytes); LT012 and LT053 are covered |
| LT060 | cancel with full windows | `Pipe` drop, `Cancel`, §5.7, `NodePublisher::end`, `Trigger::Cancelled` | covered | – |
| LT061 | publishes, window not one in flight | `Pipe<PublishLink>` (`Bytes{floor: CONTROL_FLOOR}`), `Retry{attempts: None}`, `NodePublisher::trigger` | covered | – |

### 1.7 `notes-digest.md` §5 features checklist

IDs are F5<sub-section>.<n>, one per bullet of §5 in order, with the digest line. Statuses checked against the current interfaces.md (2026-11-25); citations are by section, because its line numbers move. Totals: 94 covered, 19 partly, 0 missing.

| ID | Feature | Interface items | Status | Missing |
|---|---|---|---|---|
| F5a.1 (:581) | `fg.project(name, store=, cluster=)` | py `project()` (if. §2.7), §6.1 row (`_native.Runtime`/`Client`, `ProjectHost::open`), `FG_TOKEN` (§6.7) | partly | the default store `~/.fieldgraph/<name>` and the file `~/.fieldgraph/credentials` are named nowhere in if. (no `.fieldgraph` path in the body) |
| F5a.2 (:582) | `fg.op` wraps functions, async functions, generators, async generators, classes | py `op` (if. §2.7), §6.1 shapes row, py `Worker` (§2.7); the worker loop runs async functions and generators (§9.1 "Python"; §1.3 `workers/worker.py` row) | covered | — |
| F5a.3 (:583) | `name=` | §6.1 row, `PlanError::DuplicateOp` (if. §2.4) | covered | — |
| F5a.4 (:584) | `init=` | §6.1 row, `Assign.init` (if. §3.2), `ArgValue::Value` (§2.2 graph types) | covered | — |
| F5a.5 (:585) | `batch=` | §6.1 row, `batching.rs` (if. §1.2, §7.1), `Pipe<WorkerBatch>` (§2.1) | covered | — |
| F5a.6 (:586) | `by=` | §6.1 row, `BY_BUCKETS` (if. §2.2 graph types), `derive` (§2.4 `keys.rs`) | covered | — |
| F5a.7 (:587) | `key=` | §6.1 row (worker loop `_id`, `rows_from_entries`, `Part.ids`, coordinator duplicate and upsert check, §5.2 step 3) | covered | — |
| F5a.8 (:588) | `stream=` | §6.1 row, `ParamSpec.stream` (if. §2.2 graph types) | covered | — |
| F5a.9 (:589) | `concurrency=` | §6.1 row, py `Worker` | covered | — |
| F5a.10 (:590) | `retries=`, `timeout=` | §6.1 rows, `run_stage` (if. §2.6), py `Worker` per attempt; worker window `Count(1)` with `timeout=` (§9.1 "Stage loop") | covered | — |
| F5a.11 (:591) | `resume=` | §6.1 row, `last_resume` (if. §2.6), `resume_rule` (§2.4), `CallPlan.resume` per `by=` bucket, recomputed on every re-lease (§2.2 graph types) | covered | — |
| F5a.12 (:592) | six shapes | §6.1 row, `Shape` (if. §2.2 graph types), `RowOp`/`ExpandOp`/`StreamOp` (§2.6 variants) | covered | — |
| F5a.13 (:593) | generator `return` → `.result`; each `iter()` a new pass | `Return`, `Read` with field `pass` (if. §3.2), §6.3 `Table.result`, `result_call_key` (§2.4) | covered | — |
| F5a.14 (:594) | class `close()` before exit; actor rejects `stop`/`__enter__`/`__exit__` | py `Worker` (`workers/worker.py`): `close()` with a 30 s kill (if. §1.3); class ops get the actor rejection check (§9.1 "Python") | covered | — |
| F5a.15 (:595) | definition errors | `PlanError::DuplicateOp` (if. §2.4), py `graph/ops.py` (§2.7) | partly | batch with yield/stream params, `by` without stream, `resume` on an unannotated param and the dynamic-code warning are given to no named check (not in `PlanError`, if. §2.4, nor in §9.1 "Python") |
| F5a.16 (:596) | docstrings, field docs, SQL comments as descriptions | catalog `ops.doc` (if. §4.7), `TableSpec.doc` (§6.2 `doc=` row) | partly | where descriptions are extracted (docstrings, field docs, SQL comments) is not named |
| F5a.17 (:597) | `@fg.graph` | §6.1 row, `NodeKind::Graph`, `pool.rs` fused slots (if. §1.2), one call per (row, op) (W1, §9.7) | covered | — |
| F5a.18 (:598) | `fg.Batch` | py `Batch` (if. §2.7), `batching.rs` (§1.2) | covered | — |
| F5a.19 (:599) | `fg.secret` | §6.1 row: py `secret`, `ArgValue::Secret`, C `secrets.rs` into `LeaseSpec.secrets` (if. §2.2), the node answers the worker `secret` request from the lease (§3.3 "Worker → node"); RF-R7 → `LeaseSpec.secrets/values` (§9.1) | covered | — |
| F5a.20 (:600) | `RecipeConflict`, `VersionGone`, `PermissionDenied` | §6.3 rows | covered | — |
| F5b.1 (:604) | `p.name` | py `Project` (if. §2.7) | covered | — |
| F5b.2 (:605) | `p.table(...)` | §6.2 rows, `ProjectHost::declare` (if. §2.5), `Tables::declare` (§2.3), `sync_literal` (§3.3) | covered | — |
| F5b.3 (:606) | writer rules | `TableSource::Writers` (if. §2.2 graph types), `WritersOp` (§2.6), `sql/writers.rs` (§1.2), catalog `sources` (§4.7) | covered | — |
| F5b.4 (:607) | declared `None` then a writer = feedback loop | `loops`, `LoopPlan` (if. §2.4, §2.2), `execution/loops.rs` (§1.2) | covered | — |
| F5b.5 (:608) | what is stored | `GraphIndex::stored` (if. §2.4) | covered | — |
| F5b.6 (:609) | `store=URI`; `store=False` is an error | §6.2 `store=` row, `open_store` (if. §2.5, §3.3); the `store=False` refusal in py `Project.table` (§9.1 "Python") | covered | — |
| F5b.7 (:610) | `disk_cache=`, `index=`, `doc=` | §6.2 rows, `declare` with `index`, `doc`, `store` and `RunRequest.index`/`docs` (if. §3.3, §2.2 graph types), `indexes::index_column`, `drop_index`, `BlockCache` (§2.3) | covered | — |
| F5b.8 (:611) | table name rules | py `project.py` name rules (if. §1.3; §9.1 "Python") | covered | — |
| F5b.9 (:612) | `p.view(...)` | §6.2 row: py `Project.view`, `define_view`, `classify`, `sql_over` (if. §2.3), `ViewOp`; `external.rs`, `system.rs` (§1.2) | covered | — |
| F5b.10 (:613) | `p.worker(...)` | §6.2 row, `WorkerSpec`, `placement.rs` (if. §1.2, §2.5 `plan_placement`) | covered | — |
| F5b.11 (:614) | `p.run` signature | py `spec` (if. §2.7), §6.2 row | covered | — |
| F5b.12 (:615) | run rule | `ProjectHost::plan` (if. §2.5), `JobPlan.fixed`/`live_tables` (§2.2 graph types), `PlanError::Stale` (§2.4) | covered | — |
| F5b.13 (:616) | `follow=True` | §6.2 row, `execution/follow.rs` (if. §1.2) | covered | — |
| F5b.14 (:617) | `refresh=` | §6.2 row: `JobPlan.refresh`, `slices`; the lease carries the slice SQL and the leased node evaluates it (K-COORDREAD); cache Delete part `DeleteRows::Keys` | covered | — |
| F5b.15 (:618) | `keep=` | §6.2 row: `kept_keys`, catalog `kept`, `fg.ops.keeps`, `PlanError::Keep*` (if. §2.4); no legacy keys (§2.2 graph types, §7.3) | covered | — |
| F5b.16 (:619) | `limit=` | §6.2 row, `JobPlan.limit`, `cap` (if. §2.2 graph types), catalog `limited` | covered | — |
| F5b.17 (:620) | job `name=` | §6.2 row (`RunRequest.name` → catalog `jobs.name`) | covered | — |
| F5b.18 (:621) | planning errors | `PlanError`, `checks::check`, `Recorded` (if. §2.4; §9.1 maps F5b.18 there) | partly | `PlanError` (if. §2.4) has no variant for an unknown `ops=` name, a `limit=` sample upstream (§6.2 `limit=` row names a `checks` rule but no variant), a stored column never computed, or a diamond through an unlisted per-row node (unverified: whether `ReadTwice` is that check; its line has no comment) |
| F5b.19 (:622) | `p.diagram` → dict | `ProjectHost::draw` (if. §2.5), `describe` (§2.4); rows sampled by a data node, one query for all boxes (§6.2, §3.3 `draw`) | covered | — |
| F5b.20 (:623) | `p.job(id)` | §6.2 row (py `Job`, C `status`) | covered | — |
| F5b.21 (:624) | `p.drop(name \| job_id \| "cache:<op>")` and refusals | `ProjectHost::drop` (if. §2.5), `gc::drop_plan` with the refusals (§2.3), request `drop` (§3.3), `Backend.drop` (§2.7), §6.2 `p.drop` row | covered | — |
| F5b.22 (:625) | `p.gc(target)` and report keys | `ProjectHost::gc(target)` (if. §2.5), `Backend.gc(target)` (§2.7), `gc::collect`, `Collected` with the nine keys (§2.3, §6.2 `p.gc` row) | covered | — |
| F5b.23 (:626) | `p.sql(query, params)` | `ProjectHost::sql(query, params, recipes)` (if. §2.5), `Backend.sql(query, params, recipes)` (§2.7), `SqlEngine::sql(query, params)` (§2.3), request `sql` with `params` (§3.3) | covered | — |
| F5b.24 (:627) | `p.get` | §6.2 row (`call_blob`, `value`, `sql`) | covered | — |
| F5b.25 (:628) | `p.actor` | §6.2 row, `actor_open` (if. §3.3), `ActorOp` (§2.6), `ActorLink` and `Backend.actor(…, idle_s)` (§2.7); DDP calls to rank nodes as `Push` (§3.3) | partly | ≤ 64 unanswered calls, one driver, the rank-0 reply and the rejection list are not stated; where `idle="10m"` is parsed into `idle_s` is not named |
| F5c.1 (:632) | `Column.__getattr__`; `bool(Column)` raises | §6.3 row (py `Column`, `ArgValue::Column{fields}`); `graph/refs.py` kept (if. §2.7) | covered | — |
| F5c.2 (:633) | `Table` attributes, `__setitem__`, `__delitem__` | §6.3 rows; `__delitem__` → `ProjectHost::delete_recipe` (if. §2.5) | covered | — |
| F5c.3 (:634) | `of`, `append`/`update`/`delete`, `result` | §6.3 rows: `NodeKind::Of`, `OfOp`, `Backend.append/update/delete` → `ProjectHost::edit` (if. §2.5, §2.7), `result_call_key` | covered | — |
| F5c.4 (:635) | `Value.__getattr__`, `Op.name`, `Op.__call__` | §6.3 rows | covered | — |
| F5c.5 (:636) | `Job.id`, `Job.status` | §6.3 row (C `jobs.rs`, catalog `jobs.status`); a cancel in progress reads as `running`, no `cancelling` status (if. §4.7 `jobs` row, §5.7) | covered | — |
| F5c.6 (:637) | `Job.wait` never cancels; per-op summary on stderr | `ProjectHost::wait` (if. §2.5, §6.3); py `Job.wait` prints the stderr summary (§9.1 "Python") | covered | — |
| F5c.7 (:638) | `cancel`, `progress`, `logs`, `pin` | §6.3 rows, `Progress` (if. §2.2); `Job.logs(follow=True)` polls `fg.logs` (§9.1 "Python") | covered | — |
| F5c.8 (:639) | `Actor` methods, `stop`, context manager | §6.3 rows: `ActorLink.call/stop/flush/detach` (if. §2.7) → `actor_call`, `actor_stop`/`actor_flush`/`actor_detach` kept (§3.3; §9.1 maps F5c.8 there) | covered | — |
| F5c.9 (:640) | `Future.result` | §6.3 row | covered | — |
| F5c.10 (:641) | `Result` | §6.3 row | covered | — |
| F5d.1 (:645) | `FOR VERSION AS OF` job and call | §6.4 row: `SqlEngine` refs through `CatalogView::head(table, VersionRef::Job)` from `table_versions` (K-R10); `VersionRef::Call` (if. §2.2); job refs by the rule of §5.4 "Job refs", never by listing tags (§4.5) | partly | how a `'<call>'` ref resolves (rows read up to the call's final cursor) is not stated: §6.4 names only `VersionRef::Job`, and §5.4 "Job refs" has no rule for `VersionRef::Call` |
| F5d.2 (:646) | external tables and rejections | `external.rs` (if. §1.2), `FG_ICEBERG_*` (§6.7), `PlanError::ExternalUnversioned`/`ExternalDeletes` (§2.4) | covered | — |
| F5d.3 (:647) | cross-project reads, shares | §6.6 auth row, catalog `shares` (if. §4.7), `share` request (§3.3) | covered | — |
| F5d.4 (:648) | streaming vs set-based | `classify`, `ViewShape` (if. §2.3) | covered | — |
| F5d.5 (:649) | set-based views settle; duplicate `_id` fails the job | `RowKind::Settled` (if. §2.2), followed views in `follow.rs` (§6.6 sql row); a view whose rows repeat an `_id` is refused (`check_unique`, §9.7 "view `_id` uniqueness"); `DuplicateId` (§1.2 `error.rs`, §4.2 "Ids and upserts") | covered | — |
| F5d.6 (:650) | reference views vs materialized | `tables/refs.rs` (if. §1.2) | covered | — |
| F5d.7 (:651) | `<table>:sources` view | `sql/writers.rs` (`_source` writer arms, if. §1.2), catalog `sources` (§4.7) | partly | the `<table>:sources` view is named nowhere in if. |
| F5d.8 (:652) | `map_concat`, `any_value`, IN subqueries | `sql/functions.rs` (if. §1.2, §7.1) | covered | — |
| F5d.9 (:653) | `now()` only with `store=False` | py `Project.view` check (if. §9.1 "Python"); unsnapshotted external reads: `PlanError::ExternalUnversioned` (§2.4) | covered | — |
| F5e.1 (:657) | `--version`, `--help` | §6.5 row (clap `version` attribute); every clap command and flag kept (if. §7.2 `apps/fg/src/lib.rs` row) | covered | — |
| F5e.2 (:658) | `fg server` | `Server::new`/`start` (if. §2.5, §6.5) | covered | — |
| F5e.3 (:659) | `fg node` | `NodeHost::run` (if. §2.6, §6.5), `check::missing` and `check.rs` (§6.5, §7.1) | covered | — |
| F5e.4 (:660) | `fg worker start`/`stop` | §6.5 row: `worker` request, `stop_worker` (if. §3.3) | covered | — |
| F5e.5 (:661) | `fg project rm` | `remove_project` (if. §3.3, §6.5) | covered | — |
| F5e.6 (:662) | `fg secret set`/`rm` | `ProjectHost::set_secret`, `remove_secret` with `SecretRevoked` (if. §2.5, §6.5) | covered | — |
| F5e.7 (:663) | `fg sql` | §6.5 row (`FG_SQL_FORMAT`) | covered | — |
| F5e.8 (:664) | `fg gc [TARGET]` | `ProjectHost::gc(target)` (if. §2.5), §6.5 `fg gc [target]` row; local: `gc::collect` after `check_not_claimed` | covered | — |
| F5e.9 (:665) | `fg graph` | `ProjectHost::graph(job, rows)` (if. §2.5), §6.5 row | covered | — |
| F5e.10 (:666) | `fg wait` exit codes 0/1/2/3 | §6.5 row: exits 0 succeeded, 1 failed or cancelled, 2 still queued or running, 3 partial | covered | — |
| F5e.11 (:667) | `fg ui` | §6.5 row | covered | — |
| F5e.12 (:668) | `fg token create`/`revoke` | §6.5 row (`auth::Registry`) | covered | — |
| F5e.13 (:669) | `fg share` | §6.5 row (`share`, catalog `shares`) | covered | — |
| F5e.14 (:670) | `fg store set`/`unset` | §6.5 row (`auth::sts`, catalog `stores`) | covered | — |
| F5e.15 (:671) | `fg update` | §6.5 row (`version.rs`, `update.rs`) | covered | — |
| F5f.1 (:675) | system columns | if. §4.2, §6.4 `_id`, `_pos`, … row (`columns.rs`, `LeaseSpec.positions`, `resume::cursor_column`) | covered | — |
| F5f.2 (:676) | `fg.jobs` | catalog `jobs` (if. §4.7), `system.rs` (§6.4) | covered | — |
| F5f.3 (:677) | `fg.calls` | `CallRecord` (if. §2.2), §6.4 rows (time split, `args`, `partition`), `calls_recent` (§4.1, §4.6) | partly | `gpu_seconds` always 0 (C-SYS-013) is still not addressed: no `gpu_seconds` in if. |
| F5f.4 (:678) | `fg.ops` | catalog `ops`, `kept` (if. §4.7), §6.4 row | covered | — |
| F5f.5 (:679) | `fg.errors` | `system/` Lance tables, Append parts from `NodePublisher` (if. §4.1, §6.4) | covered | — |
| F5f.6 (:680) | `fg.logs` | `system/` Lance tables (if. §4.1, §6.4) | covered | — |
| F5f.7 (:681) | `fg.workers` | catalog `workers` (if. §4.7), §6.4 row | covered | — |
| F5f.8 (:682) | `fg.recipes` | catalog `recipes` (if. §4.7), §6.4 row | covered | — |
| F5f.9 (:683) | `fg.versions` | catalog `table_versions`, a row on every coordinator commit (if. §4.7); §6.4 `fg.versions` row: kinds job and edit (`job` NULL for an edit), maintenance filtered out | covered | — |
| F5f.10 (:684) | `fg.tables` | §6.4 row | covered | — |
| F5f.11 (:685) | `fg.edges` | `Fleet` (if. §2.3), `StageEnd.waits` → `Progress` (§2.6, §6.4) | covered | — |
| F5f.12 (:686) | `fg.projects` | `Fleet` (if. §2.3, §6.4) | covered | — |
| F5f.13 (:687) | `fg.nodes` | `Fleet` (if. §2.3, §6.4), `leases {lo, hi}` as partition ranges (§6.4, §8 Q4) | covered | — |
| F5f.14 (:688) | internal tables | catalog tables (if. §4.7: `job_graphs`, `sources`, `shares`, `job_code`, `codes`, `coverage`; `leases`, `logs`, `kept_calls` not created) | partly | `fg.tracebacks` is named nowhere in if. |
| F5f.15 (:689) | internal columns | if. §4.2 (`__fg_id_idx`, `__fg_btree_<c>`, `__fg_zone_<c>`), §6.6 sql row (`__fg_hash`) | covered | — |
| F5g.1 (:693) | storage contract | if. §4.1 paths, `write_contract` (contract 4 kept, no refusal; §2.3, §4.1), job tags (§4.5), `tables/refs.rs` | partly | `_gc` and the `fg.ref.*` view metadata are named nowhere in if.; `blobs.lance` loses its `bytes` column (§4.1 `blobs.lance` row, §4.4 "`blobs.lance` rows") and `logs/` goes (§4.1), while the contract the digest calls frozen lists `bytes` and `_fieldgraph.json` stays contract 4 (§4.1) |
| F5g.2 (:694) | store roots, `store_id`, per-org paths | `Store::open` (if. §2.3), `new_store_id` (§1.2 `ids.rs`), catalog `stores` (§4.7) | partly | `gs://` and `<root>/<org>/<project>` are named nowhere in if. |
| F5g.3 (:695) | retention | `gc.rs`, `gc::collect`, `GC_INTERVAL` (if. §2.3), `FG_RETENTION` (§6.7), pinned jobs kept (§6.3 `Job.pin()` row), `VersionGone` (§2.3 `sql/refs.rs`) | covered | — |
| F5h.1 (:699) | settings table | if. §6.7 (every variable of the settings table is in its rows) | covered | — |
| F5h.2 (:700) | other variables | if. §6.7, incl. `AWS_ENDPOINT_URL`, `AWS_REGION` → S `credentials.rs` | covered | — |
| F5h.3 (:701) | internal plumbing and memory variables | if. §6.7 rows: `FG_WORKER_*`, `FG_HOST_POLICY`, `FG_ARENA_BYTES` (N `processes.rs`, `launch.rs`; py `Worker`); `LANCE_MEM_POOL_SIZE`, `MIMALLOC_*`/`MALLOC_*` (set by `fg node`) | partly | `FG_NODE_ADDRESS` and `FG_UPDATED_TO` are named nowhere in if. |
| F5h.4 (:702) | worker env (DDP variables, `CUDA_VISIBLE_DEVICES`, stripping) | if. §6.7 row (worker DDP variables, `CUDA_VISIBLE_DEVICES`: `processes.rs`, `launch.rs`, py `Worker`); §6.6 secrets row (no `FG_*`, no cloud credential variables in the worker environment) | partly | memory settings are not stripped: §6.7 says `LANCE_MEM_POOL_SIZE`, `MIMALLOC_*`/`MALLOC_*` are "passed through to workers", against the feature's stripping; the DDP names and the `MASTER_PORT` range 20000–39999 are not stated |
| F5h.5 (:703) | files | if. §4.1 coordinator state directory (`jobs.json`, `projects.json`, `tls/`, `version`, `auth.json`), `_coordinator.json` | partly | `identity.json`, `~/.fieldgraph/credentials`, the host policy JSON and the systemd/k3s deploy files are named nowhere in if. |
| F5i.1 (:707) | auth behaviours | if. §6.6 auth row (`server.rs` `authenticate`, tickets, relay; `tls.rs`; `auth/*`; `readable`) | covered | — |
| F5i.2 (:708) | transports | `transport/conn.rs` over Shm/Unix/Tcp, `arena.rs` (if. §1.2, §7.1); test mode: `TransportKind::Direct` goes and workers run in the client over the in-process queue, `fg.workers.transport` = `inprocess` (§6.6 workers row; py `Worker(link)`, §2.7); `FG_LOG=fgp=trace` (§6.6 transport row) | covered (unverified: that the in-process queue hands batches off by reference; §2.7 and §6.6 do not say) | — |
| F5i.3 (:709) | worker behaviours | if. §6.6 workers row; `close()` with a 30 s kill in `workers/worker.py` (§1.3); restart backoff 0.1 s → 5 s (`Retry::BACKOFF`, §2.1) | covered | — |
| F5i.4 (:710) | updates | `version.rs`, `update.rs` (if. §1.2, §6.5) | covered | — |
| F5i.5 (:711) | blobs | `BLOB_CHUNK` 8 MiB (if. §1.2), `SMALL_PACK` 32 MB (§4.4), `DependsOn::BlobPack` (§2.2, §5.4), `settle` request kept (§3.3) | covered | — |
| F5i.6 (:712) | execution constants | `Config{commit_interval 10 s, commit_bytes 64 MB, …}` (if. §1.2 `config.rs`), `FLOOR_BATCHES` (§6.6 execution row); chunk lanes replaced by partition leases with rebalance `Shrink`/`Shrunk` and hand-off by `FG_HANDOFF_MS` (§5.8, §6.6 partitions row) | partly | the ~100 ms compute chunks, source chunks of 256 yields or 50 ms and the ~256 MB stream read-ahead are not stated |
| F5i.7 (:713) | table behaviours | if. §4.2 (fragments `FRAGMENT_ROWS` 2^21, compaction classes of 8, upserts by `_id`, `__fg_btree_<c>`/`__fg_zone_<c>`, "Types"); py `codec.py`, `tensors.py` (§6.6 tables row) | partly | "≤ 4 chains" is not stated; the documented "≤ 65,536-row fragments" and "compaction every 64 commits" change (§4.2 "Fragments", "Compaction"; docs edited at the swap, §9.8) |
| F5i.8 (:714) | partitions | if. §6.6 partitions rows, §5.6, §5.8 | covered | — |
| F5i.9 (:715) | UI | `fg-ui` `http.rs` routes (if. §1.2), `tables/sizes.rs` cached by version (§1.2), §6.6 ui row | partly | the caps (20,000 calls per job read, 200-row sample popup, `/sizes` sampling 256 rows, `/sql` ≤ 1000 rows) are not stated |
| F5i.10 (:716) | skill `skills/fieldgraph/` | — | partly | outside the swap and not addressed by if. (no `skills/` in the body); its text must follow any SQL change |
| F5i.11 (:717) | library (design §11) | — | partly | in `examples/speech/library/`, outside the swap and not addressed by if.; needs only the unchanged API (`__init__.pyi` kept, if. §7.1) |

### 1.8 `notes-digest.md` §4 open bugs

C1–C7 and backlog 2(b) are fixed in today's code that the rewrite replaces, so each is a rule of the rewrite with its test: interfaces §9.7 (covered). C8, W1 and W2 are also §9.7 rows, but the digest marks them only partly fixed, so they keep rows below. Statuses re-taken against the current interfaces.md (review-9 N4); cites are by section, since the file is still being edited. Closed and left out (the digest or risks-fieldgraph §8a marks them fixed): 4b diagram layout panic, view-params encoder, planning checks of :458; 4c 1→N view read, `fg.errors` rows, empty `t.of`, follow on an empty table, run-rule R1/R2, `partial`; 4d bugs 1–18; 4e bugs 19–23 and 25; 4f-G, J, K, L, M; 4h st1–st3, P0/P4/L1–L5/story 8, F1/F2, exp3; RF §8a later passes reading `latest_version`, streaming call that always raises.

"Covered" means the rewrite has a rule or item that makes the bug impossible.

Totals: 27 covered, 17 partly, 16 missing (60 rows; before: 7 covered, 21 partly, 32 missing).

| ID | Bug | Interface items | Status | Missing |
|---|---|---|---|---|
| C8 (:445) | int overflow found late | §9.7 row "C8" (codec raises naming the column; `cast_unified` refuses an int beyond 2^53 into Float64, §2.3); §9.1 "Python" | partly | §9.1 "Python" says the codec checks the int range "at the first batch", but §9.7 row "C8" and its test raise only at the batch that holds the value; no item catches a later value at the first batch (RF:925 leaves this open: a declared `-> int` type) |
| W1 (:446) | op inside a graph ran twice | `_named_twin`, `_same_call` (§1.3 `graph/spec.py`, §2.7); `pool.rs` fused slots; §9.7 row "W1" with two tests | covered | – |
| W2 (:447) | unstored view evaluated twice | one `ViewOp` stage whose output edge all readers read, `skip_unread` (§9.7 row "W2", §7.2 `E/runtime.rs`) | covered | – |
| 4a by= docs (:448) | state keyed by k | — | missing | docs fix; §6.6 names no `by=` docs change |
| 4a deferred (:449) | past 262k rows the diff is slow | `changed_ids` (§2.3) | partly | no bound stated for `changed_ids` |
| 4b panic (:453) | panic → exception | one guarded `_native` entry (§9.1 "Python", 4b) | covered | – |
| 4b view SQL (:455) | view over a same-job column or a live input not checked at planning | `PlanError::ViewSql` (§2.4); §9.7 row "view checks at planning" (a view over a live or not-yet-written input is checked when it runs) | covered | – |
| 4b pickle (:457) | aware time, complex, range pickled | codec kinds for aware time, complex and range (§9.1 "Python", C8); bytearray is already native (RF:905) | covered | – |
| 4b docs (:459) | `fg worker --connect` in docs | `fg worker start --connect` kept (§6.5) | missing | docs fix of AGENTS/CLAUDE.md (notes-digest:459); not named in interfaces.md |
| 4c.2 (:464) | `store=False` view columns not readable by another view | §9.7 row "4c.2": a `store=False` view is a graph node with an edge to each reading view (the named test is W2's, which does not read computed columns from another view, RF:927) | covered | – |
| 4c.3 (:465) | `_id` uniqueness checked per batch only | `DuplicateId` across parts and nodes (§4.2 "Ids and upserts", §5.2 step 3, `IdFilter`); views: `check_unique` (§9.7 row "view `_id` uniqueness") | covered | – |
| 4c.4 (:466) | under follow, a row appended at start read while the start version is recorded | §9.7 row "4c.4": `fg.jobs.inputs` records the first read's version and each consumed `Committed` version | covered | – |
| 4c.6 (:468) | `Any`, `ndarray`, `Tensor` columns appear only once rows exist | §9.7 row "4c.6": `declare` types the column from the annotation, as `Maintenance::AddColumns` | covered | – |
| 4c.7 (:469) | flaky WorkerDied | — | missing | needs a run; interfaces.md names no test or step-8 run for it |
| 4c.9 (:471) | dedup resume `VersionGone` | `CallPlan.resume` recomputed from committed state on every re-lease (§2.2) | partly | cause never found (CB:97); the failing test (`tests/test_workers.py:1562`, RF:945) is not named in interfaces.md |
| 4c.10 (:472) | pyo3 panic at exit | atexit hook (§9.1 "Python", 4c.10) | covered | – |
| 4c.13 (:476) | `p.diagram` step status | `describe(.., current)` (§2.4 `diagram.rs`) | partly | status values (current / data behind / code behind) not defined |
| 4c.17 (:479) | identifier case changes a view's key | `normalized_sql` folds unquoted identifiers (§9.7 row "4c.17") | covered | – |
| 4c.18–19 (:480–481) | reads out of `_pos` order (writers, upserts, `by=`) | §9.7 row "4c.18-19": readers merge by `_pos` up to the lowest uncommitted range start across producers (`Committed.ranges`); `Order::Pos` (§2.3) | covered | – |
| 4d.a (:486) | compaction test passed once | `compact` (§2.3); new compaction tests (§9.7, §10 R10-B1) | partly | `test_a_job_committing_often_keeps_its_table_compacted` (RF §8b) is not named; needs runs |
| 4d.b (:486) | edit lock held by a node that stops reading | `Committed` pushed on each node's node-control stream (§2.1 links table `NodeControl`, window `Bytes{floor: CONTROL_FLOOR, cap: MAX}`); edits share the next cycle in receive order (§9.2) | partly | unverified: whether a node whose window is full holds the commit or the next edit (not stated), and whether a node that stops reading but keeps sending `Progress` is ever declared lost (§5.6 "node lost" names only a dropped connection or missing `Progress`) |
| 4d.c (:486) | cost of the a5672f2 wait | tail polls deleted (`Committed` push, §2.2) | covered | – |
| 4e.24 (:491) | double log build | commit logs deleted (§4.1, §6.6) | covered | – |
| 4e.26 (:491) | stale prepare forever | `Committer` on its own heads (§2.3); `TableCommit` rebuilds a `CommitConflict` on the new head (§2.1 links table) | covered | – |
| 4f-A (:495) | blocklist recompute O(table); no query counter | — | missing | no rule or counter in interfaces.md |
| 4f-B (:496) | ops reading `__file__` re-key | py `op_key` (§2.7) | missing | no rule for `__file__` or module-named strings |
| 4f-C (:497) | hand-off polls | `Push`, `Committed`, `LiveLog` (§2.2, §3.2) | covered | – |
| 4f-D (:498) | whole-column rewrite; DataReplacement conflict message | op files per (fragment, op) with one write rule (§4.2 "When an op file is written", ≤ ⌈D_f / T⌉ + 1 PUTs, §9.6); one Lance transaction per table per cycle through `Pipe<TableCommit>` (§5.3 step 4, §8 Q5); `DataReplacement` not used (§8 Q3) | covered | – |
| 4f-E (:499) | envs built at lease; GPU fractions summed per node; GPU kept to job end; reservations block planning | `plan_placement` kept (§2.5, "Kept"); the node starts the job's workers when the lease arrives (§9.1, LJ003) | missing | all four; LJ003 keeps workers (and envs) starting at lease receipt, which RF:913 names as the bug |
| 4f-F (:500) | poisoned lock, orphans, ENOSPC, link drop | ENOSPC counts as budget full (§2.3 `BlockCache`; §7.1 `batching.rs` ENOSPC text); `fail_orphans` (§2.5, §5.5 step 7); node rejoin and edge deadline (§5.6, §2.1 `Retry`) | partly | poisoned locks (RF:916) and orphaned worker processes on cluster nodes (no process-group kill, RF:918) have no rule |
| 4f-H (:502) | labels and cert from the token | auth kept (§7.2 `S/auth/registry.rs`); `fg token create --hosts` (§6.5) | partly | RF:919: fixed only for node tokens that name hosts; no rule or doc for tokens without hosts |
| 4f-I (:503) | error needs a second query; `information_schema`; "batching queue stopped"; `fg.calls` lags | `calls_recent` (§4.6) and `fg.calls` rows with the outputs (§9.1 "Python", LJ002); `batching.rs` reused with small changes (§7.1) | partly | the error in one query, `information_schema` (RF:920) and the "batching queue stopped" text (RF:921) have no rule |
| RS4 live (:508) | `ReadOrder::Arrival`; continue rewinds to 0 | arrival-order fallback goes (§7.2 `G/streaming/live.rs`); readers merge by `_pos` across producers (§9.7 row "4c.18-19"); resume from `CallPlan.resume` (§2.2) | covered (unverified: `LiveLog::order` still returns `ReadOrder`, §2.4; whether `Arrival` stays a variant is not stated) | – |
| O1 (:509) | 1.1 s idle gap | nodes hold no catalog and make no catalog query (§2.3 `CatalogView`); §9.5 "O1"; `LeaseSpec.graph_hash` | covered (unverified: the figure is a step 8.7 budget, §9.5) | – |
| O2–O5 (:509) | path items | inline parts, `Count(1)`, `Progress` push, `HeadsHandler` (§2.1, §2.3, §3.2) | covered | – |
| O6 (:509) | 49 KB lease | `LeaseSpec` with per-field budgets, ≤ 256 KiB in path chunks (§2.2 "Lease size", §3.2 `Lease`) | covered (unverified: the after-idle cost of a chunked lease is priced in §9.5, not measured) | – |
| O7 (:509) | rerun 0.45 s vs 0.40 s gate | rerun at 2 RTT (§5.5 step 5; §9.4) | covered | – |
| O8 (:509) | trace predates two commits | — | missing | needs a run; none named |
| C-EXEC-006 (:513) | Postgres catalog races | `CatalogTx`; reads wait for transactions in flight (§4.7 "Reads after a reply"); nodes open no catalog (§2.3 `CatalogView`) | partly | no test or run named for the race (acc/B.md:162) |
| C-SCALE-004/005 (:514) | commit logs and PUT rate | `Publish`; commit logs deleted (§4.1) | covered | – |
| C-SCALE-014/015, C-PERF-006 (:515–517) | coordinator memory, scale bottleneck, CPU per commit | §5.1 "Bounded by" column (no per-row state); per-step CPU budgets checked by step 8.7 (§9.5 "Framework CPU per step at A") | partly | need runs: no run named for coordinator memory at 1M rows or for the 50-machine projection |
| C-QUAL-031 (:518) | whole-result `_id` sets | `changed_ids` (§2.3) | partly | no rule bounds the diff and view `_id` sets that RF:923 names |
| C-DOC-002, C-CLI-005 (:519–520) | QUAL-031 limit undocumented; sim tests skipped | — | missing | doc; owner choice (RF §8b: the "GPU-pinned" part is fixed) |
| C-SYS-013 (:521) | `gpu_seconds` = 0 | — | missing | no item reports GPU time per call (RF:924) |
| C-ACT-057/063 (:521) | hardware evidence | — | missing | needs hardware runs; none named |
| 4g.N1–N17 (:523–539) | never-rechecked list | `diagram.rs` (N5); the `extra` map item is recorded open (§9.7 row "notes-digest §4 'Part: codec'") | missing | N5 covered; the other 16 have no rule, and interfaces.md names none of the tests notes-digest:522 asks for |
| 4h `->>` (:546) | JSON operators | — | missing | no JSON functions registered in `SqlEngine` (RF:930) |
| 4h F3, F5 (:549) | run order on a fresh store; CTE names drawn as tables | — | missing | the two tests notes-digest:549 names are not in interfaces.md |
| 4h exp1 (:550) | view and N→1 after an append | `PlanError::Stale` (§2.4) | partly | the settling test (notes-digest:550) is not named |
| 4h speech_fakes (:552) | ids collide in a hand-written UNION | writer ids `<writer>:<id>`; a view whose rows repeat an `_id` is refused naming it (`check_unique`, §9.7 row "view `_id` uniqueness") | covered (unverified: that `may_repeat_ids` is set for a UNION ALL view) | – |
| 4i.1 (:556) | gc race: a commit names an erased blob | `Part.known` and the deleted-hash set (§4.4 "Blobs named without being written"; §9.7 row "gc race", three tests) | covered | – |
| 4i.2 (:557) | unbounded deletes; hash join does not spill | — | missing | no bound on orphan and gone-row deletes, no SQL memory limit (RF §8c) |
| 4i.3 (:558) | soft disk bound | `BlockCache::pin` with priority classes (UD059), `sweep`, ENOSPC as budget full (§2.3) | partly | a hard bound (evict before write, FRD:592-612) is not stated |
| 4i.4–6 (:559–561) | coverage reads every row; test-mode RNG; moving a table | `Coverage::uncovered` per consumer and per-block `digest` (§2.3); `Tables::copy_to` for `store=` moves (UD062, §2.3) | partly | test-mode RNG of concurrent streaming calls has no rule; `copy_to` names no check for a running writer (RF §8c) |
| 4i.7 (:562) | cross-project reads not tagged | — | missing | no rule: gc keeps only this project's tags and pins (RF:940) |
| 4i.8 (:563) | design §10 limits | UNION order by `_pos` merge (§9.7 row "4c.18-19"); others various | partly | the other DES §10 limits (RF §8c) have no rule or doc change |
| 4i.9 (:564) | concurrent same-key calls delete each other's yields | `RunningCalls`: a later job with the same call key waits for the call's end, then plans again (§2.5; §5.1 "running calls", FRI 16, US017) | covered (no test named) | – |
| 4i.10 (:565) | node opens its own SQLite catalog | node `SqlEngine` over `CatalogView` backed by `ControlPlane::head`/`job_status` and the lease (§2.3); nodes hold no catalog (UD068) | covered | – |
| 4i.11 (:566) | `definitions()` leaves out writer tables | — | missing | no rule for writer tables in current definitions (`sql/current.rs`, §1.2; RF:939) |
| 4i.12–14 (:567–569) | bench problems; never measured; partition tests | step 8.7 measures store rates and CPU budgets (§9.5, §4.4 "Scattered reads") | partly | the BEN problems, real-S3 and multi-machine runs, and the four partition tests under `-n 4` are not named |

risks-fieldgraph §8 (RF:888–1058) agrees, and names three of its fixes that interfaces.md keeps the old mechanism for: `Config.inflight_batches` 4 (interfaces §1.2 `config.rs` vs RF:936 "window in bytes"), `batching.rs` reused with small changes that do not include the queue's own error (§7.1 vs RF:921), `plan_placement` kept (§2.5, whose comment cites "risks-fieldgraph:904", now the panic row; vs RF:914 per-device placement).

### 1.9 `notes-digest.md` §1 invariants

Covered (an interface item keeps it): I1–I4, I6, I10, I11, I13–I17, I19, I20 (the earlier "mechanics wrong, risk R6" is settled: one transaction per cycle, interfaces.md §2.3 `CommitBatch`), happy stories, diagram rule; AG-R1–R4, R6, R9–R11, R13–R32; run Rules 1, 2, 3, 5, 8, 9; FRI 1, 2, 8, 9, 11, 14, 15, 17, 18, 19, 20, 23, 27–31, 34, 36–39, 42, 43, 46–53, internals line; G1–G4, G6, G8–G13, G15, G17–G23.

The table below keeps rows that are now covered, with status covered, rather than moving them into the list above. Totals: 35 table rows: 24 covered, 11 partly, 0 missing; before: 0 covered, 32 partly, 3 missing (FRI 7, FRI 16, FRI 25). The "Covered" list above is unchanged and not re-checked in this pass.

| Invariant | Interface items | Status | Missing |
|---|---|---|---|
| I5 / AG-R5 | `OpCache`, `Coverage`, `plan_placement`; the worker loop runs async functions and generators (§9.1 "Python", F5a.2) | covered | – |
| I7 / AG-R7 / Rule 10 | `Pipe`; `LeaseSpec.secrets/values` (§2.2, RF-R7 per §9.1); m = 19 path connections and k striped bulk connections (§2.1 "Path connections", "Bulk connections") | covered | – |
| I8 / AG-R8 | §5.2 step 2, §5.6, §5.7; store deadline `Retry::STORE` (§2.1, RF-K5); node lost by missing `Progress` (§5.6 table, RF-K4); stall rule (§5.8) | covered | – |
| I9 | `batching.rs` (OOM split, §1.2); a failed batch is bisected down to the failing row (§9.1 "Stage loop", LT031, I9) | covered | – |
| I12 / AG-R12 | §5.1 (every state has a "Bounded by"); refresh slices go by reference, the slice SQL once per op (§2.2 `LeaseSpec.plan`); `jobs.json` holds `JobEntry{.., request, inputs}`, not plans (§4.1) | covered | – |
| I18 / Rule 11 | `graph_hash`, py `op_key` cache; env check per lock digest (§7.1 `env.rs`); a hit-only job gets no lease (`Planned.work` None, §2.5, §5.5 step 5) | partly | env start at first miss and "worker starts only on uncovered rows": §9.1 (LJ003) starts the job's workers when the lease arrives; `Assign` work on the receive loop is only a "must avoid" item of §9.5 "Framework CPU per step at A" |
| Rule 4 | `DependsOn::Rows` (§2.2; §5.4 "Across tables"); readers merge by `_pos` across producers (§9.7 row "4c.18-19") | covered (unverified: that `_pos` range order equals "by writer, then each writer's own order", RD:155-160) | – |
| Rule 6 | `PlanError` (§2.4) | partly | no variant for a `limit=` sample upstream, a diamond through an unlisted per-row node or an unknown `ops=` name (F5b.18, notes-digest:621), though §9.1 maps F5b.18 to `PlanError` |
| Rule 7 | `Planned.work`; slices evaluated on the leased node (K-COORDREAD, §6.2 `refresh=`); `draw` rows sampled on a data node (§6.2 `p.diagram`) | partly | per-device placement (`plan_placement` kept, RF:914); worker release at end of input (RF:915) has no rule |
| Rule 12 | `own`, `fail_orphans` (§2.5); `Retry.deadline` (§2.1): store 600 s, edge `DEAD_PEER + EDGE_GRACE`; cancel deadline 30 s (§5.7 step 5); writers pause with a reason (`BlockCache`, "publish buffer full") | covered (the publish link has no deadline on purpose: a lease never ends because the coordinator was away, §2.1 "Publish link", UC021) | – |
| RR invariants | `Publisher`, `Pipe`; one retry layer, every lower layer at 0 retries (§2.1 "One retry layer", R12) | covered (Lance's reader keeps its 3 hard-coded retries, accepted in §2.1) | – |
| FRI 3 | §5.4 "Job refs": per table, the job's last version there or its input version from `jobs.inputs`; `fg.job` on every version (§4.6) | covered | – |
| FRI 4 | `VersionRef::Call` (§2.2); a `_cursor` version is the one that met its `DependsOn::Rows` (§5.2, K-CURSOR, US016) | partly | how `'<call>'` resolves to exactly the rows the call read is not stated (`sql/refs.rs` "as today", §5.4) |
| FRI 5 / G24 | contract 4 kept, no refusal of old stores (`write_contract`, §2.3; §4.1 `_fieldgraph.json`) | covered | – |
| FRI 6 | `DependsOn`; one version per table per cycle (§5.3 step 4); §5.4 "Across tables" (FRI 6) | covered | – |
| FRI 7 | `DuplicateId` across parts, nodes and edits (§4.2 "Ids and upserts", §5.2 step 3, §9.2); after compaction (§4.2 "Compaction", R8-B1); writer ids `<writer>:<id>`; §9.7 rows "duplicate `_id` across nodes" and "view `_id` uniqueness" | covered (an id from another job upserts, as `docs/features/tables.md:44-53`) | – |
| FRI 10 / G5 | `LeaseSpec.positions` from the project's `pos` counter blocks (§4.7 "Counters") | partly | no rule makes a source row's `_pos` independent of which lease or node took its range |
| FRI 12 / G5 | `LiveLog`; arrival-order fallback goes (§7.2 `G/streaming/live.rs`); merge by `_pos` (§9.7 row "4c.18-19") | covered (unverified: `LiveLog::order` still returns `ReadOrder`, §2.4) | – |
| FRI 13 / G14 | `PartKind::Update` (§2.2): the delete and the new rows land in one version (§5.2 step 3); 1→N children by `DeleteRows::Pos` in the part with the first new children (§4.2 "1→N children") | covered | – |
| FRI 16 | `RunningCalls`: a later job with the same call key waits for the call's end, then plans again (§2.5; §5.1 "running calls") | covered (no test named) | – |
| FRI 21 | `ActorLink`; the node replies only after the `Published` ack of the publish carrying the call-log row (§2.6 `execution/actor.rs`; §9.7 row "FRI 21") | covered | – |
| FRI 22 | a stored view with no rows is created empty with its schema (§9.7 row "empty stored view"); one version per cycle (§5.3 step 4) | covered (unverified: that a set-based emit larger than one cycle's take still lands in one version) | – |
| FRI 24 | `Committed`, `RowKind::Deleted` (§2.2); edits reach stored views (C1), follow deletes (C2), diffs include `_pos` (C5) (§9.7 rows) | covered | – |
| FRI 25 | `Maintenance::Restore(u64)` exists ("version copy (UD044)", §2.3) | partly | no rule uses it, or anything else, for a params switch back (RF-U5, UA054); §9.7 row "FRI 25, 32" and §4.2 "Compaction" use "FRI 25" for compaction carrying op files, which is not FRI 25 |
| FRI 26 / G7 | `OpCache::entries` (§2.3); fragments with failed rows get no coverage row (`Coverage::record`, UD021) | partly | no rule that a failed cell gets no cache entry |
| FRI 32 | retry (same job, same `_pos`) is a no-op, so the stored row keeps its cells (§4.2 "Ids and upserts", §5.6 step 5; §9.7 row "FRI 25, 32", test) | partly | the upsert half: another job's upsert deletes the old row and appends a new one, and no rule says its downstream cells carry over |
| FRI 33 | within one `_id`, an upsert and a delete apply in receive order, the later wins (§5.3 step 3, §8 Q5); take check under compaction (§4.2 "Compaction"); `test_upsert_then_delete_of_one_id_in_one_cycle_leaves_it_deleted` (§9.7) | covered | – |
| FRI 35 | `Retry.deadline` (§2.1); cancel deadline (§5.7); stall rule and hand-off (§5.8); `Committer` on its own heads (bug 26 gone) | covered | – |
| FRI 40 | `gc.rs` (§2.3 `collect`: spares tagged versions, pinned jobs, live parts, the head); `Part.known` and the deleted-hash set (§4.4); hourly `GC_INTERVAL` beside running jobs | partly | cross-project reads are not tagged (4i.7); unverified: whether a running job's leased input versions that carry no tag are spared |
| FRI 41 | `drop_plan` refusals as the stub (`__init__.pyi:216-227`, §2.3); no refusal of old stores (§8 Q1, K-OLD) | covered | – |
| FRI 44 | `fg.calls.partition` = the row's root `_id` partition in both lease modes (§5.8, §6.4) | partly | interfaces.md keeps today's meaning (`docs/features/partitions.md:16-20`); the invariant says the unit's first fragment |
| FRI 45 | no kernel setting is changed (§2.1 "Sockets", FRI 45); striping over k connections (§2.1 "Bulk connections") | covered | – |
| FRI owner constraints | §5.1 "Bounded by" column; publish spill bounded by the disk budget (§2.1 "Publish link") | covered (unverified: the node-control window is `cap: MAX`, §2.1 links table, so the bound on unacked `Committed` pushes to a node that stops reading is not stated; see §1.8 4d.b) | – |
| FRI Lance limits | one Lance transaction per table per cycle, a `Merge` only when the cycle adds fields (§5.3 step 4, §8 Q5); `DataReplacement` not used (§8 Q3); one commit in flight per table (`Count(1)`); no commit across tables (§5.4 "Across tables") | covered | – |
| G16 | `Blobs::known` probe before writing (§4.4 "Dedup", UD052, UD056) | partly | dedup at take is not stated; unverified: whether two nodes that write one new hash in the same cycle both store it (risk O2) |


---

## 2. Gaps

Each item says what interfaces.md must add or change, and the cases that need it. Grouped by the interface file of section 1.2 of if.

Note: every gap of this section is decided in interfaces.md (index: §9.1). Each item below ends with "Decided:" and the section that holds the signature or rule, checked against interfaces.md as of 2026-11-25 after reviews 9-10; "open" marks what is still undecided. Line numbers "(:n)" in the item text point into the first version of interfaces.md. The items stay as the reasons for those decisions.

### 2.1 `fg-protocol` `pipe.rs` (if. §2.1, :319-401)

- **Window rate per round trip.** `Window::Bytes` measures "bytes completed in the last second" (:346-348). Measure over the last RTT, so the window doubles per RTT. (LT003, LT012, LT053, LT059) Decided: interfaces.md §2.1 `Window::Bytes` (rate over the last rtt, :361-370).
- **Starting window.** `Pipe::new` takes a starting window: the last window to the same peer and link kind, kept per peer on the node. (LT003, LT023) Decided: interfaces.md §2.1 `PipeOpts` "Starting window" (:396-400).
- **Striping.** One `Pipe` stripes bulk transfers over k = ⌈bandwidth × RTT / 4 MiB⌉ connections; small messages (leases, publishes, acks, progress) use their own connection (risks-network:22-26). (LT015, LJ022, LJ042, LJ058, LJ062, LJ023) Decided: interfaces.md §2.1 "Bulk connections" (k = ⌈BW_p × rtt / 3 MiB⌉, :484) and "Path connections" (:483).
- **Throttling.** Halve the window on 503/429; add one request per RTT after a success. (LT051) Decided: interfaces.md §2.1 `Window::Bytes` (:364-365).
- **Retry layers.** Replace "store links use `Some(1)`, object_store retries inside" (:385) with explicit settings: `client_max_retries`, `lance_aimd_max_retries`, Lance's reader retries, and a `RetryConfig` for fg's own object_store 0.13.2 (default 10) (risk R12, R20). Choose one retrying layer. (LT051, UC030, UC031) Decided: interfaces.md §2.1 "One retry layer: the `Pipe`" (:475), except Lance's reader, which keeps its hard-coded 3 retries inside one `StoreRead` attempt ("accepted", same bullet); see LT051.
- **Deadlines.** `Retry` gets `deadline: Option<Duration>`. Store links (`StoreRead`, `StorePut`, `TableCommit`): back off up to 10 minutes, then fail with the store error and a "store" reason in `fg.edges`. `EdgePush`: deadline instead of `None`. (UC029, UC030, UC031, risk RF-K5) Decided: interfaces.md §2.1 `Retry.deadline` (:384-394) and the links table; the publish link keeps no deadline on purpose (:478).
- **Edge windows.** `EdgePush` floor 64 MiB only for `EdgeKind::Stored`; `Bounded` gets 4 batches + 2·r·s·L. One window per peer connection shared by its edges, node total ≤ 2·BW·L, floor one batch per edge. (LT017, LT019, LT021) Decided: interfaces.md §2.1 links table `EdgePush` row and `PipeBudget` (cap = the node's share of 2·BW·L, :365-369).
- **`Ack` timing.** Edge `Ack` when the receiver dequeues or accepts within its disk budget, not "per MiB received". (LT016, LT017, LT049) Decided: interfaces.md §2.1 `EdgePush`, §2.6 `Inbox` (ack at end of stream, R8-N5, :213).
- **Unacked bytes on disk.** `EdgePush` keeps unacked bytes as references into its spill. (LT023) Decided: interfaces.md §2.1 (§9.1 row "§2.1 … unacked on disk").
- **New links.** `ActorCall` (client ↔ data node, `Window::Bytes`, retry `None` with the durability window) (LT057, LJ049); a client → coordinator link that redials for 60 s and resends `wait`/`progress`/`cancel`/`pin` (UC027). Decided: interfaces.md §2.1 links table `ActorCall` row (:504) and the client link (§9.1 row §2.1).
- **`SqlStream`.** `Count(SQL_WINDOW)=8` becomes `Window::Bytes` (8 MiB / 0.15 s = 56 MB/s otherwise). (LJ058) Decided: interfaces.md §2.1 `SqlStream` row, `Bytes{floor: 8 MiB}`, `SQL_WINDOW` deleted (:507).
- **`StorePut`.** Add multipart create and complete requests; state that `put_pack`, `write_fragment`, `write_cells` PUT through it with 16 MiB parts, or set `LANCE_INITIAL_UPLOAD_SIZE` / `LANCE_UPLOAD_CONCURRENCY` at node start (add both to §6.7). Per-prefix request-rate cap in `StoreRead`/`StorePut`. (LJ021, LJ024, LJ062, LT013, LT050, LT053, UD054) Decided: interfaces.md §2.1 `StoreRead`/`StorePut` rows (per-prefix caps, unverified S3 figures, :497) and multipart over 16 MiB (§2.3 `Blobs::put_pack`, :1245).
- **Read joining.** `BlobFetch`/`StoreRead` join blobs of one pack into one read ≤ `BLOB_CHUNK`; hash → (pack, offset, len) lookup; read ahead for the next batches. (LT010, LT013, LJ025) Decided: interfaces.md §4.4 "Locate" and `Blobs::locate` (§2.3); adjacent ranges joined up to 16 MiB (§2.1 `StoreRead` row, :497).
- **Probe and scan reads through `Pipe<StoreRead>`.** `OpCache::probe` index pages and `sql/provider.rs` scans use the pipe with in-flight ≥ 2 × bandwidth × RTT / request size. (LJ005, LJ013, LJ014, LJ055, LJ056) Decided: interfaces.md §2.1 `StoreRead` row (in-flight GETs = k × 4 MiB / request size, :497).
- **Socket buffers.** `transport/net.rs` sets `SO_SNDBUF`/`SO_RCVBUF` to the window, capped by the OS (risks-network). (LT015) Decided otherwise: interfaces.md §2.1 "Sockets" (:490): buffers stay unset so both sides autotune; striping works around the 4 MiB send cap.

### 2.2 `fg-protocol` `control.rs`, `message.rs`, `graph.rs` (if. §2.2, §3)

- **`Hello` / `join`.** Add `leases: Vec<(job, generation, BTreeMap<table, Vec<u64>>)>` for rejoin (UC007, UC020, UC021, UC022, UC024, UC028, UC039; risk RF-K12). Add `protocol: u32`; a mismatch gets one `Error` naming both versions, only `update` is served (UC084, RF-R14). Fix the status text "+`plans`" → "+`graphs`" (:1129). Decided: interfaces.md §3.2 `Hello` row (`graphs`, `protocol`, `process_start`, `leases: Vec<LeaseReport>`, :1947); a rejoin is adopted only from the same process, any other loss is a whole re-lease (§5.6).
- **`Publish`.** Add `error: Option<WireError>` for a lease-level failure (env build, ENOSPC, store deadline, edge cut) → `JobOutcome::Failed`. (UC054, UC078, UC029, UC030) Decided: interfaces.md §2.2 `Publish.error` (:541).
- **`PublishAck`.** Add `budget_full: bool`; the node then PUTs its inline parts itself. (LT037) Decided: interfaces.md §2.2 `PublishAck.budget_full` (:693), §5.2 step 6.
- **`DependsOn`.** Add `Call { call: String }` (met when the call's record has committed) (UA015, UA085, US091, US003). Add `Cells { table, column, fragments: Vec<u64> }`, or let DataReplacement/Append parts (no per-cycle `Merge`, interfaces.md §5.3) report the `_pos` ranges they cover (US018, US020, US048, US085, US090). `Rows` needs "after the last kind of the cycle" or a kind field (LJ031, LJ033). Decided: interfaces.md §2.2 `DependsOn::{BlobPack, Rows, Call, Cells}` (:667-679, `Cells` over `FragmentRef`); one Lance transaction per table per cycle (§5.3), so `Rows` needs no kind field.
- **`Committed`.** Add the new fragments' `FileRef`s (or manifest delta, zstd) and small new rows inline; send it also to nodes serving SQL or reading the table, and to a loop's live reader. (US010, US043, US046, US047, US054, LT004, LJ044, LJ045, LJ054, LJ055, LJ063) Decided: interfaces.md §2.2 `Committed` (manifest delta, rows for followed edits, index section, R9-N7, :724); full notices only to nodes that open the version (R8-N1; egress §5.3, :2394).
- **`LeaseSpec`.**
  - `positions` holds several ranges per table, each with its producer id, so a re-lease hands over a lost node's ranges and committed prefix (UC008, UC010, UC013, US044, US082). Decided: interfaces.md §2.2 `LeaseSpec.positions: BTreeMap<String, Vec<LeasedRange>>` (:792).
  - Add `secrets: BTreeMap<String, Sealed>` for the job's secrets, passed by `Assign`, and the result-blob name of each Value the job reads (UA041, risk RF-R7/R7b). Decided: interfaces.md §2.2 `LeaseSpec.secrets`, `.values` (:807-811).
  - Add the yields-table head (version + manifest entry of the fragment holding the resume yield), or put the location in `CallPlan.resume` (US005, US033, US037, US041, US060, US085). Decided: interfaces.md §2.2 `CallPlan.resume` per bucket (:953).
  - `InputHead` gains the manifest size and index-section bytes (risk R16). Decided: interfaces.md §2.2 `InputHead` (R7-N2).
  - Cap the lease at ~14 KB (≈ 40 leased fragments at 330 B each) or send it in parts (risks-network:27-29, R5, LT045). Decided: interfaces.md §2.2 "Lease size" (≤ 256 KB, one message, bulk chunks past 256 KiB, `LeaseMore` deleted, :743, :923).
  - Remove "`blobs` moved to `LeaseSpec`" (:578): the struct has no such field (risk O6). Decided: interfaces.md §2.2 (no `blobs` field; §9.1 row §2.2, K-O6).
- **Peer updates.** A `Peers` push (or a re-sent `Lease` with a new generation) to surviving nodes when a stage moves. (UC010, UC015, UC016, US026, US033, US044) Decided: interfaces.md §5.6 (every loss fences the job and re-leases it whole; `Peers` on the node-control stream, §2.1 :461; `Peers.moved` removed).
- **`Cancel`.** Optional call/group scope, or a rule that surviving DDP ranks are stopped by a new generation (`LeaseEnd::Moved`). (UC014) Decided: interfaces.md §5.6 whole re-lease (a new generation stops every rank; `LeaseEnd::Moved`, §2.6 :1643).
- **`Progress`.** Add an edges-down field. (UC029) Decided: interfaces.md §3.2 `Progress` row (`edges_down`, `units_left`, :1977).
- **`CallPlan.resume`.** Per bucket: `BTreeMap<u32, YieldPoint>` (US030, US031). Recomputed from committed state on every re-lease (US037, US051, US085, UC011, UC012, UC014, UC017). Decided: interfaces.md §2.2 (:953).
- **Edge `Kind` / `Push`.** Add a "parent call ended" marker so a streaming LEFT JOIN on `_parent` can emit childless parents (UA057, US070). `Kind::Settled` is per (stage, generation) and voided on re-lease (US090). Decided: interfaces.md §2.2 `RowKind::ParentEnded` (:914, :948); edge streams are per (edge, generation), §2.1 (:463).
- **Blobs on edges.** Allow blobs under a threshold on `Push` (if.:1118 forbids it). (LJ029, US039) Decided: interfaces.md §3.1 "Blobs on edges" (≤ 1 MiB as `Push{kind: Blobs}`, R9-B1, :1935).
- **Inline limits.** The 256 KiB cut depends on the link; edits inline up to 16 MiB; send inline parts in earlier publishes so the final publish stays ≤ ~14 KB. (LJ012, LJ015, LJ040) Decided: interfaces.md §3.1 "Inline publish parts" and "Edits" (edits over 16 MiB by client `Upload` stream); the final publish stays up to 256 KB and is priced in §8 Q18 (LJ040, :2816).

### 2.3 `fg-protocol` §3.3 request methods

- **Edits.** Add client → coordinator `append`, `update`, `delete` with rows inline; the coordinator writes the data file in parallel with the txn, takes `_pos` locally, uses `__fg_id_idx` on its disk for `_id` lookups. This replaces the data-node route (:1200-1208, :1572) and `ControlPlane::reserve`. (UA028, UA042, UA044, UA067, US043, US046, US047, UD026–UD032, UC018, LT004, LJ012, LJ044, LJ051, LJ052) Decided: interfaces.md §3.3 `append`/`update`/`delete` rows (:2026), §2.3 `write_edit`, §2.5 `ProjectHost::edit` (edits waiting on a table share one cycle, R9-N5), §9.2; `ControlPlane::reserve` deleted (§7.3, :2771).
- **Node → coordinator `head(project, table, at)`** returning `InputHead`, job tags resolved from memory or `table_versions`; and `job_status(job)`. (UD034–UD036, UD068, UD070, LJ054, LJ057) Decided: interfaces.md §2.2 `ControlPlane::head`/`job_status` (:936-937), served to SQL nodes through `CatalogView` (§2.3, :1334-1335); job refs from the pinned manifest copy (S7, §9.4).
- **Client → coordinator `stored_recipes(table)`** → `[(column, recipe, graph node, call-site blob hash, job, rows)]`, replacing `sql` + `job_graph` + `job_code` before submit. (UA065, UA086, UA087, risk RF-R11) Decided: interfaces.md §3.3 `stored_recipes` (:2031), §2.5 (:1543).
- **`declare`** returns the existing kind and definition. (UA044, UA051) Decided otherwise: interfaces.md §3.3 `declare` replies `()` (:2028, §2.5 :1518); K-SMALL row of §9.1.
- **`sql`** takes `params` and the client's unplanned recipes; `ProjectHost::sql` and `Backend.sql` gain `params`. (UA082, F5b.23) Decided: interfaces.md §3.3 `sql` row (:2032), §2.5 `ProjectHost::sql` (:1540).
- **`gc`** takes `target: Option<&str>` (`gc::collect`, `ProjectHost::gc`, `Backend.gc`, `fg gc`). (UD045, F5b.22, F5e.8) Decided: interfaces.md §3.3 `gc` row (:2033), §2.3 `gc::collect(.., target, ..)` (:1373), §2.7 `Backend.gc(target)` with no `now` flag (R10-N6, :1830).
- **`set_index`, `doc=`, `store=`** ride in `TableSpec`/`RunRequest`; `p.table`/`p.view` send nothing for writers or stored views (usecases-api §0.5). (UA045, UA049, UA050) Decided: interfaces.md §3.3 `declare` row (`set_index` deleted; `index`, `doc`, `store` in `TableSpec` and `RunRequest`, :2028).
- **Bundle.** A `Backend` method uploads the bundle before `submit`; `submit` carries only the hash; the client keeps an on-disk record of uploaded hashes per store and drops the entry after a refused run; the node fetches the bundle by hash in parallel with the input read. (UA091, LJ004) Decided: interfaces.md §3.3 `upload_bundle` (:2029), §2.7 `Backend.upload_bundle` with the client's on-disk record per store (:1811). Open: no rule found that drops the record after a refused run (grep "refused run": 0 hits).
- **`actor_open`** replies when placement picks the node (a notify, lock per (project, actor)) and can carry the first call through the relay. (US055, LJ048, risk RF-R6) Decided: interfaces.md §3.3 `actor_open` row (:2035).
- **`drop`** gains the job-id and `cache:<op>` forms with their refusals. (UD041–UD043, F5b.21) Decided: interfaces.md §3.3 `drop` row (:2034), §2.3 `drop_plan` (:1378-1384).

### 2.4 `fg-store` (if. §2.3)

- **`commit.rs` `CommitBatch` / `Committer`.**
  - Drop the per-cycle `Merge`: an op file on an existing fragment is a `DataReplacement`, one transaction per op's field set; a new fragment's base and op files go in one `Append` (`FileRef` groups several files per new fragment); `add_columns(AllNulls)` once per op definition before the job's first wave (risk R6). (UA036, UA037, UC067, UC070, LJ035) Decided differently: interfaces.md §2.3 `CommitBatch` (:1087-1130): every cycle of a table is exactly one Lance transaction, an `Update`, or one `Merge` carrying the whole cycle when it adds fields; no per-field-set `DataReplacement`, no `add_columns` (typed `declare` is `Maintenance::AddColumns`, :1135); `PartKind` = `Append`, `OpFiles`, `Delete`, `Update` (:595-606).
  - Add `PartKind::Update` (Lance `Update`/RewriteRows) for editable updates, re-appends of an `_id` and 1→N refresh, so Delete + Append is one version (risks R8, RF-R2; invariant 13). (UA004, UA044, UD023, UD027, US006, US008, US015, US059, LJ051) Decided: interfaces.md `PartKind::Update` (:604), `CommitBatch.updates` (:1124); 1→N children by `DeleteRows::Pos` in the same `Update` part (§4.2 "1→N children", R10-B2, :2169).
  - Add `rewrites` (compaction, pack rewrite), `indexes` (CreateIndex), `overwrite` (drop), `drop_columns`, and a Restore / version-copy kind; say where each goes in the §5.3 order. (UD024, UD040, UD041, UD043, UD044, UD049, UD050, UD064, UD065, UD066, UA054) Decided: interfaces.md `CommitBatch.rewrites` riding the next `Update` (:1118-1123, §4.2 "Compaction"); `Maintenance::{CreateIndex, DropIndex, DropColumns, Overwrite, Restore}` alone in their transaction (:1134-1143).
  - `Committer::kinds` counts transactions, not kinds (several DataReplacement field sets). (LJ037) Decided: moot, one transaction per cycle (interfaces.md §2.3 `CommitBatch`, :1087-1088).
  - Reuse `HeadsHandler` (`S/session.rs:155-345`) instead of a new `MemoryCommitHandler` (risk R1). Rules (a)–(d) of risk R3: `WireDataFile.file_size_bytes` non-Option and `physical_rows` always set; `with_skip_auto_cleanup(true)`; `LANCE_USE_VERSION_HINT=0` on the local file system; `Head` holds the Lance `Dataset`. Coordinator may assign fragment ids itself (risk R9). Decided: interfaces.md §2.3 `HeadsHandler` and R3 rules (:636, :1195, §5.3 :2387); fragment ids: the producer names `FragmentRef::Job{generation, n}` and the coordinator derives the Lance id from base-file names (§5.1, S2).
- **`tables/write.rs`.** `DeleteRows` gains `Keys(FixedSizeBinaryArray)` for cache `__fg_key`, `Source(String)`, `Job(String)` (UA068, UD013, UD014, UD041, UD042, LJ036). `write_edit` takes the `Dataset`, checks every `_id` exists and names the missing ones, reads unchanged columns for an update (UD027, UD030, UA044). Add `sync_literal(..., hash) -> Option<Vec<Part>>` with a `_id` diff (UD031). `drop_after` becomes `async fn drop_after(ctx, table, call, pos) -> Result<Part>` (US006, US031, US059, US075). Decided: interfaces.md §2.3 `DeleteRows::{Ids, Pos, Keys, Source, Job}` resolved by the coordinator at take (`resolve_deletes`, :1005-1022), `write_edit` (:1027-1036), `sync_literal` (:1038-1041); §2.6 `drop_after` (:1769, :1792).
- **`tables/mod.rs` `Tables`.** Add `tag_delete` (UD042, UD044) and `copy_to(table, dest)` (UD062, UA048). `Head` gains a row count (UA074, risk RF-R10). Decided: interfaces.md §2.3 `Tables::tag_put`/`tag_delete`/`copy_to` (:990-994); `Head{.., rows}` (§5.1).
- **`tables/indexes.rs`.** Add `drop_index` or a `set_index` that drops left-out columns. (UA049) Decided: interfaces.md §2.3 `drop_index` (:1083), `Maintenance::DropIndex`.
- **`coverage.rs`.** `digest` takes the fragment's manifest entries (per-field file paths, deletion file), not rows (UD003, UD004, UD006, UD028). Add `carry(table, rewrites)` (UD024) and `remove(table, consumer?, column?)` (UD040, UD043, UD049). Fragment key = Lance id or external file path (UD072, LJ009). Keep a maintained uncovered set per (table, consumer), updated at commit (LJ007, US051). Fragments with failed rows get no `Covered` row (UD021). Decided: interfaces.md §2.3 `Coverage` (:1224-1239).
- **`cache/store.rs` `OpCache`.** `index_delta` uses `OptimizeOptions::append()` (`Some(0)`) and `merge(k)`, ≤ ~8 live segments (risk R14); sized per cycle, tiered, run during the job, not only after the reply (LT008, LJ020). Search segments in parallel, read deletion vectors only where a row was found, small first batch (LJ005, LJ014); read a whole segment when probes exceed pages/8 (LT006). (The per-segment bloom filter of LT005 is refuted by risk R15.) Decided: interfaces.md §2.3 `OpCache` (:1208-1220), §4.3. A membership filter now exists for `__fg_id_idx` segments only (`IdFilter`, a blocked Bloom filter, S6), not for op caches.
- **`blobs.rs`.** Add `known(&[Key]) -> Vec<bool>` (UD052, UD056, risk O2); `put_file(path, hash) -> Pipe<StorePut>` streaming multipart from a file, by rename or hard link (US019, UD054, LJ021); `prune`/pack rewrite (UD050). §4.4: drop `READ_BYTES` and `READ_MIN`, `UPLOAD_BYTES` per node, packs under several prefixes (LT010–LT013, LT052). Decided: interfaces.md §2.3 `Blobs::{put_file, known, prune}` (:1250-1265), blob read budgets deleted (:156), 16 pack prefixes (§4.4, unverified store rates, :2892).
- **`disk.rs` `BlockCache`.** `pin`/`unpin`, a priority class for `disk_cache` tables, per-project directories, ENOSPC = budget full (UD059, UC066, UC078, LT049). Read-ahead block ≥ 16 MiB or one block per GET (LT002, LT006, LT054). Decided: interfaces.md §2.3 `BlockCache::pin` (:1275), `disk.rs` row (16 MiB blocks, ENOSPC as full, :157).
- **`sql/*`.** `SqlEngine::new` takes a `CatalogView` trait (served by the node → coordinator `head`/`job_status` requests) instead of `Catalog`, so nodes hold no catalog (UD068, risk O1, 4i.10). `sql/refs.rs` raises `VersionGone{job}`, "job is running", "not a call" (UD036, UD047, US016) and resolves job refs from `table_versions` (LJ057, risk R10). Decided: interfaces.md §2.3 `CatalogView` (:1334-1335), `sql/refs.rs` (:163, :1331).
- **`gc.rs`.** `collect` and `drop_table` return `Vec<CommitBatch>` or take `&Publisher`, so every commit goes through the per-table queue (§5.3 step 5 stays true) (UD040–UD045, UD049, UD050). Add `drop_job`, `drop_cache`, the hourly `GC_INTERVAL` timer (UD042–UD044). Share an erased-hash set with `Publisher`; spare files named by queued or in-flight parts and uncommitted node PUTs (UD048, LJ061, 4i.1). Keep a per-version file list (LJ060). Delete collected jobs' tags first (risk R18). Decided: interfaces.md §2.3 `gc::collect` and `drop_plan` return commits for the queue (:1363-1384), `GC_INTERVAL` (:1363), one `drop` for job and `cache:<op>` forms (no `drop_job`/`drop_cache` functions), per-version file lists (:171), deleted-hash set and `Part.known` (§4.4 :2214).
- **`system.rs`.** `Fleet` methods take the caller's `Access` (UC058). Map `cancelling` to `running` in `fg.jobs` (UC073, risk RF-K6). Decided: interfaces.md §2.3 `Fleet` with `Access` (:1354-1356); no `cancelling` status exists (:1355).

### 2.5 `fg-graph` (if. §2.4)

- **`checks.rs` `PlanError`.** Add `RefreshNotRun{op}`; `KeepAndRefresh`, `KeepNotRun`, `KeepNotPerRow`, `KeepNoOtherCode`, `KeepGroup` (DDP op); `CostColumn{op, table, column, reason}`; `ViewColumn{view, column}`; `WriterTypes{table, column, writers}`; `StoreUnseen{uri, store_id, nodes}`; `WorkerTooBig{worker, need}`; `PackageNotLocked{op, package}`; `EndlessWriterFirst{reader, endless, finite}`; `ExternalUnversioned{table, snapshot}`; `ExternalDeletes{table}`; a view-SQL check (4b); `PolicyRejects` gains `reason`. `check()` takes `Head.schema` per table and node limits. (UA019, UA047, UA048, UA058, UA061, UA068, UA071, UA090, UD017, UD063, UD072, UD073, US027, US074, LJ017, UC060, F5b.18) Decided: interfaces.md §2.4 `PlanError` (:1428-1451, with `ViewSql` for 4b) and `check(.., heads, limits)` (:1453-1456). Its case-ID comments are partly off (see the consistency pass at the end).
- **`keys.rs` + catalog.** A per-op tombstone counter feeding `Identities::node`, stored in catalog `counters`. (UD014, UD015) Decided: interfaces.md §2.4 `Inputs.tombstones` and the call key (:1415-1421), §4.7 "Counters".

### 2.6 `fg-coordinator` (if. §2.5, §5)

- **`plan.rs`.** Track running calls in memory: a later job with the same call key waits for the call's end, then plans again (US017, invariant FRI 16, 4i.9). Do not read table bytes: the leased node evaluates `refresh=` slices (lease carries the SQL) (UA069, risk RF-R9). DDP stored-input dealing (US024). Start workers on lease receipt (LJ003). Decided: interfaces.md §2.5 running calls (:1620, §5.1 :2322), `plan.rs` without slice evaluation (slices on the node, :179, :757), DDP dealing and LJ003 (§9.1 case-ID paragraph, `streaming.rs`, `processes.rs`).
- **`host.rs`.** `draw` and `graph(job, rows)` sample on a data node, one query for all boxes (UA081, UC077, risk RF-R8). Test mode writes `job_graphs.progress` at each commit (UC002). Decided: interfaces.md §3.3 `draw`, `graph` row (:2036); §5.3 test-mode progress (:2398).
- **`leases.rs`.** `fragment_leases` takes the previous holders (invariant 51) (UC069, UC022). No `Progress` for G while holding a lease = lost (UC020); a lease whose `lease_done` arrived is not re-leased (UC019). Decided: interfaces.md §2.5 `partition_leases` with previous holders (:1612-1616), §5.6 event table and re-lease step 2, §5.8.
- **`jobs.rs` / `jobs.json`.** Name the `JobEntry` fields for fragment leases and submit order; persist only ids, generations, cancel flags and request hash, appended per change (UC022, UC071, UC072, risk RF-R13). Decided: interfaces.md §4.1 `JobEntry{project, job, submit_order, generation, request, inputs}` (:2074-2078); it stores the whole `RunRequest`, not only its hash.
- **§5.2.** Duplicate-`_id` check across parts and a `DuplicateId` error kind; client and node check first (UA006, UA053, UD079, F5d.5, risk RF-R4). Inline `_cursor` filled with the version that met its `DependsOn`, not the head at receipt (US016, LJ033). Decided: interfaces.md §5.2 step 3 (`IdFilter`, `IdPages`, `DuplicateId`) and step 6 (cursor).
- **§5.3.** Start the commit when the publish arrives; `commit()` awaits the table's pending file PUTs before the manifest (risk R2). Commit at once only when someone waits, else once per `commit_interval`; coordinator-link budget ≤ 20% for manifests and inline parts (LT033, LT034, LT036, LT037, LJ020). Reading the existing deletion file before writing a new one is stated (LJ052). Two DataReplacement field sets in one cycle (LJ037). Decided: interfaces.md §5.3 "When a cycle starts" and pacing, §2.3 `Committer::commit(batch, writes)` (:1188), §5.2 step 6 inline budget; two field sets are moot (one transaction per cycle).
- **§5.4.** `BlobPack` is met when the `blobs.lance` manifest holding the pack is committed; the dependent part's data file may overlap (unless it carries `_cursor`), only its manifest waits (interfaces.md §5.4 dependency rule; UD052, UD053, invariant 47). Rules for dependency cycles in loops (US045) and for a refused generation (US084: decided in interfaces.md reviews 7-8 as one recovery path, a whole re-lease of the job: parts of the fenced generation are acked None and the new leases recompute from committed state; `Peers.moved` and voiding removed, §5.6). A committed-only reader holds pushed rows until `Committed` (LJ063). Decided: interfaces.md §5.4 (one dependency rule; "Cycles", R9-N6/R10-N5, :2411), §5.6, §2.6 `Trigger::ReaderWaits`.
- **§5.5.** A hit-only job writes its `fg.calls` rows (`rows_cached`) as an Append whose manifest goes in parallel with the tags (UA002, UA007, US004, US034, US040, UD001, UD002). Tags: the coordinator PUTs `_refs/tags/<job>.json` (`PutMode::Create`) itself; on manifest failure it deletes the tag (risk R10). Decided: interfaces.md §5.5 step 5 `Maintenance::Records` (an `Append` of no fragments, §4.6 "calls_recent"), §4.5 tag PUT ∥ last manifest, `Tables::tag_put`/`tag_delete` (:990-991).
- **§5.6.** Adopt per-node fragment sets from the rejoin report, not "whole jobs" (UC022). A rejoin with an old generation or an ended job gets `Cancel` (UC024, UC028, UC039). Rebuild what §5.3 step 6 queues in memory (call records, `covered` rows, failed-row counts): write them to the catalog per commit or rebuild from `fg.calls`/`fg.errors` (UC021, UC026, UD077, US050). Never-ending jobs make coverage, call records and cursors durable periodically (US037, US050, US051). Lease clocks pause while the coordinator is down (UC021). Long node↔node cut: move the reader or fail naming both nodes (UC029). A DDP group restarts whole (US026). Restart reads only versions after the catalog's last recorded version (risk R11). Re-leased nodes publish ranges under the original producer id (US044, US082). Decided: interfaces.md §5.6 "Node rejoin" (per reported lease, same process only; else `Cancel`), coordinator restart steps 4-8 (rebuild from Lance for every table, R8-B2), step 6 (lease clocks), the event table (edge cut), the one recovery path (whole re-lease, so a DDP group restarts whole; original producer ids, step 3).
- **§5.7.** A job no node holds ends `cancelled` at once (UC025, UC033, UC039); cancel deadline, then fence (LJ040). `cancelling` reads as `running` in `wait`, `status`, `fg.jobs`, `fg wait` (UC073). Decided: interfaces.md §5.7 steps 1-5 (no status value is added; after-idle cost §8 Q18).
- **`table_versions`.** A row on every coordinator commit (edit with `job` NULL, drop, compaction, index) (UD026, UD029, UD037). Add a per-transaction job id property (`fg.jobs`) so version → job holds for every version (UD076, invariant 37). Decided: interfaces.md §2.3 `CommitBatch.job` (`fg.job` on every txn, :1115), §4.7 `table_versions`.
- **Q10.** Also push the newest `IndexPages` to a node at join. (UC004) Decided: interfaces.md §4.2 "Indexes" (pushed at join and beside each lease, K-IDXJOIN; §9.5 row 1).

### 2.7 `fg-node` (if. §2.6)

- **`execution/publish.rs` `NodePublisher`.** Add `last_pending(call) -> Option<(YieldPoint, RecordBatch)>` (US011, US014, US025, US032, US036, US062, risk RF-R5); `drop_after(call, pos)` for unsent rows (US014, US015, US026); a way to withdraw published-but-uncommitted rows (or the coordinator resolves `DeleteRows::CallAfter` after the earlier Append) (US014, US015, US026, US084); "publish now" returning that publish's ack (US057); disk spill within the budget, writers paused with a reason when full, buffer bound 2 × part size (US050, UC007, UC031, UD077, risk RF-R4 area). Decided: interfaces.md §2.6 `NodePublisher::last_pending`, `drop_after`, `flush` (:1759-1769); withdrawals of published rows are `DeleteRows::Pos{.., call: Some(call)}` resolved by the coordinator at take (§2.3 :1011-1022, `CallAfter` replaced); spill and paused writers (§2.1 "Publish link", :478).
- **`Trigger`.** Add `ReaderWaits` (RR §6c P3), `Idle` (input queue empty) and `SlowRow` (row slower than `commit_interval`: inline cache entry). (US046, US052, LJ044, LJ045, LT039) Decided: interfaces.md §2.6 `Trigger` (:1779-1784), with `BlobPack` added (R9-B3).
- **`execution/edge.rs` `Inbox`.** Compare a parent's child `_id` set and restart readers that took the old set (US083, UC010); accept the new generation of a moved producer (UC013); join-index rule for re-produced entries (US088). Decided: interfaces.md §2.6 `Inbox` rules (:1682-1688); a moved producer is a new generation of a whole re-lease (§5.6 step 4).
- **`graph/streaming/live.rs` `LiveLog`** (and edge spill). `committed(ranges, version)` evicts committed segments; read-back from fragments. (US010, US073, LT016, LT018, LT032) Decided: interfaces.md §2.4 `LiveLog::committed` (:1472).
- **`execution/stage.rs` `run_stage`.** Prefetch blobs for queued batches (LT028); spread per-batch work over cores (LT024); chunk ≥ `concurrency` rows or rows in flight = 2·r·T (LT026); bisect failed batches of batched functions (LT031, I9); with `timeout=`, a hang must not hold another row (`Count(1)` or move the queued batch) (UA025); join `by=` sub-batches to 1 MiB or 1 ms (LT020). Decided: interfaces.md §9.1 "Stage loop".
- **`batching.rs`** (mark changed, not reused): in-flight cap 2 × count × concurrency (LT029); ENOSPC text (UC078). **`env.rs`** (mark changed): check `.fg-ready` / remember the env check per lock digest (UC050, risk O1). **`check.rs`**: report `tcp_wmem`, `wmem_max`, `rmem_max` and `tcp_slow_start_after_idle` and the stripe count k they imply; warn, never require a value, and change no kernel setting (invariant 45; interfaces.md §2.1 "Sockets") (LT003, LT015, LT045). Secrets cached per (job, name) (UC064). Decided: interfaces.md §7.1 reused-with-changes row (:2710): `.fg-ready`, `check.rs` prints the §2.1 values, ENOSPC text; the LT029 2× cap is withdrawn (`count × concurrency` kept, the next batch prepared); secrets cached per (job, name) (§6.1 `fg.secret` row, :2549).
- **`execution/actor.rs`.** Actor resume point after re-lease (UC017). Decided: interfaces.md §2.7 actor log position from `CallPlan.resume` (:1800), §5.6 re-lease step 3.

### 2.8 Python package and `_native` (if. §2.7)

- `git_state` on-disk cache keyed by (path, size, mtime) (UC056). `Job.logs(follow=True)` polls `time > last seen` (UC074). `Job.wait` stderr summary (F5c.6). Async functions and generators in py `Worker` (F5a.2). Class `close()` with 30 s kill and the actor rejection check (F5a.14). Table name rules, `store=False` refusal, `now()` only with `store=False` (F5b.6, F5b.8, F5d.9). Codec: int range checked at the first batch, kinds for aware time, complex, range (C8, 4b pickle). One guarded `_native` entry turning panics into exceptions; atexit hook (4b panic, 4c.10). §6.7 adds `AWS_ENDPOINT_URL`, `AWS_REGION`, `FG_WORKER_*`, `FG_HOST_POLICY`, `FG_ARENA_BYTES`, `LANCE_MEM_POOL_SIZE`, `MIMALLOC`/`MALLOC_*`, worker DDP variables and `CUDA_VISIBLE_DEVICES` (F5h.2–F5h.4). Decided: interfaces.md §9.1 "Python" paragraph (every item above) and §6.7 (:2680-2682).

---

## 3. Conflicts

Each conflict names both sources. "Allowed" = gate × 1.2 rounded up to a whole round trip of the measured link (README:70-76). T3/C = 150 ms everywhere; T4/D = 150/170/20 ms (node↔coordinator / node↔store / coordinator↔store).

Note: each conflict below is decided in interfaces.md (index §9.1; verdicts §9.4, §9.5; redesign-requests.md §6g). Each item or row ends with "Decided:" and the section, checked against interfaces.md as of 2026-11-25 after reviews 9-10. The arithmetic and "(:n)" line numbers are of the first interfaces version.

### 3.1 Owner decision: old data is reimported, so no compatibility code (README:64-68)

**K-OLD.** These items of if. exist only for stores, catalogs or keys written by today's code. Delete them.

- §8 Q1 (a) (if.:1756-1765), §4.1 (:1226) and `write_contract` "contract 5" (:594): contract 5 refuses stores that still have `logs/`. Keep contract 4 (invariant FRI 5, design :1508 freeze the layout). No case needs the refusal; UC003, UC021 and US050 only pass through it at store open. Decided: interfaces.md §2.3 `write_contract` "contract 4 as today; no refusal of old stores" (:968), §4.1 (:2063), §8 Q1.
- Catalog migration `DROP TABLE IF EXISTS logs` / `leases` (:1349, :1684) and today's `current_cells` drop carried in the reused `schema.rs` (:151): a fresh catalog simply never creates those tables. It runs on every catalog open (UC021). Decided: interfaces.md §4.7 (not created, no migration, :2293).
- `legacy_op_key`, `legacy_key_base`, `legacy_key_rest` (:576, "keep= and old stores need them"), `RunRequest` kept "unchanged" (:575) with its `keys_v2` field (`crates/protocol/src/graph.rs:439-442`, "calls whose data predates it keep their earlier keys"), catalog `kept_calls(…, legacy_base)` (:1344), the §6.2 `keep=` row "keeps `legacy_*` keys" (:1552). Today's code uses them only for caches keyed by the earlier releases' walker (`coordinator.rs:382`, `:425-471` `keys_v2_since`; `ops.py:278-300` `LEGACY_ONLY`); `kept_calls` is written only in that branch (`coordinator.rs:471`). `keep=` itself needs only catalog `kept` and `fg.ops.keeps` (memory note `keep-approved`: keep=, not its legacy branch). Also delete `Op.__setstate__`'s old-pickle path (risks-fieldgraph:1055). UA070 and UD011/UD012 stay covered without them. UD060 reaches `latest_call` "through `kept_calls`" today (usecases-storage:1058-1059), and its test `test_a_store_keyed_by_an_earlier_release_computes_nothing` is itself an old-store test; without the legacy branch `latest_call` reads `calls` by `calls_by_base` alone (unverified: reading `S/catalog/db.rs:1742` settles that nothing else needs the join). Test `test_cells_kept_with_keep_by_an_earlier_release_stay_kept` (usecases-api:1498) goes with them. Decided: interfaces.md §2.2 (legacy keys and `keys_v2` deleted, :947), §7.3 (:2775), §2.7 `graph/ops.py` without `LEGACY_ONLY` and the old-pickle `__setstate__` (:265); `latest_call` by `calls_by_base` (§9.1 case-ID paragraph, UD060).
- §5.6 "step back one version at a time" until a head has `fg.publishes` (:1496): a head without the properties comes only from a store written by today's code or a non-Fieldgraph writer, which no feature supports (design :1508 allows outside readers only). Replace with "no properties = no running-job state". (UD078 still holds: an outside writer is handled by the conflict rule of §5.3 step 5.) Decided: interfaces.md §5.6 coordinator restart step 4 ("A head without `fg.publishes` … means no running-job state").
- The reason given for reusing `S/cache/keys.rs` unchanged, "or every cache misses" (:1681), is about old caches. The reuse is harmless; the reason no longer holds. Decided: interfaces.md §7.1 now gives "correct and tested; nothing in the redesign touches key computation" (:2705).
- Not compatibility code, keep: `fgref.*` and `literal-<hash24>` tags (:1295), `_coordinator.json`, `Tables::versions`, the §8 Q11 catalog rebuild from the rewrite's own stores.

### 3.2 Owner decision: gate tolerance 20% (README:70-76)

if. states no latency gates itself, so it never contradicts the tolerance in words. Under its design these cases miss their allowed time (arithmetic in the cases cited; each is also listed with its fix in section 2):

| Conflict | Use case / risk side | if. side | Arithmetic |
|---|---|---|---|
| **K-EDIT** edit route | client sends rows to the coordinator, 3–3.5 RTT (usecases-api:51, :912-917; usecases-storage:529-535; usecases-cluster:380-382; latency-jobs:404-417; latency-throughput:249) | client → data node → `reserve` → node PUT → `Publish` → 2 commit steps → `Published` → reply (:1200-1208, :1572); ":1208 as in req §6c O" counts requests, not steps | T3: ½+1+1+½+2+½+½ = 6 RTT = 0.90 s vs allowed 3.6 → 4 RTT = 0.60 s (UD026, LJ012 at 0.75 s allowed also misses); T4: 0.66 s vs 0.228 s (UD026) / 0.45 s (LJ012). Follow edit (UA067, US046, LT004): 1.125 s vs 0.75 s. Update (LJ051): T3 1.35 s vs 1.20 s, T4 0.89 s vs 0.45 s. Decided: interfaces.md §9.2 (client → coordinator, ½ + 1 + 1 + ½ = 3 RTT: C 450, D 190; waiting edits share one cycle, R9-N5), §3.3 edit rows. |
| **K-KINDS** one transaction per kind, 2 steps each | cases count one version per table per cycle, txn PUT off the path (latency-jobs:90, :140; usecases-cluster:1226-1229, :1290-1299; usecases-api:795-797); invariant 13 "one version" (usecases-storage:477); risk R2 (txn may overlap), R6 (no per-cycle Merge), R8 | Delete, Append, Merge, DataReplacement as separate sequential transactions, each txn PUT then manifest (:1402-1418, :1259, :1456) | UC067: 7 RTT vs allowed 6. UA036/37 at +2 steps: 1.05 s vs 0.90 s. LJ031 cold: U+1350 vs U+1200. UC070 halves cycles/s. LJ035, UD029: two versions where one is expected; UD023/UA004: a visible version with the parent's children deleted. Decided: interfaces.md §2.3 `CommitBatch` (one Lance transaction per table per cycle, :1087-1130), §5.3; 1→N children by `DeleteRows::Pos` in the same `Update` part (§4.2 "1→N children", R10-B2); no txn file (S11). |
| **K-R10** tag create | risk R10 (risks-lance:500-549): Lance `create` HEADs the manifest then put-if-absent, 2 sequential; latency-jobs:91, :102-106 put tags after the manifests | tags in parallel with the last manifest, `MemoryCommitHandler` answers `version_exists` (:659-664, :1454-1458); SQL resolves job refs by tag (:1296, :1604) | +1 step on every done path: LJ026 2-GET case U+1350 vs U+1200; LJ031 warm U+1350 vs U+1200. Decided: interfaces.md §4.5 (the coordinator PUTs the tag file in parallel with the last manifest), `Tables::tag_put`/`tag_delete` (:990-991), `HeadsHandler` (K-R1); job refs from the pinned manifest copy (S7, §5.4 "Job refs"). |
| **K-COORDREAD** coordinator reads table bytes | slice evaluated on the leased node (usecases-api:1467-1473, latency-jobs:995-996, risk RF-R9); diagram samples on a data node (usecases-api:1690-1697, usecases-cluster:1441-1443, risk RF-R8, acceptance ruling d13) | `plan` evaluates slices (:172, :1551); `draw`, `graph(job, rows)` sample on the coordinator (:866-867, :1555) | UA069: ≥ 0.90 s vs allowed 0.90 s, a miss with any second read; UA081 with k ≥ 3 boxes read in sequence misses 0.45–0.60 s. Decided: interfaces.md §2.5 `plan.rs` "− slice evaluation (moved to the node)" (:179), §3.3 `draw`, `graph` sampled on a data node, one query for all boxes (:2036). |
| **K-RECIPE** stored recipes before submit | one lookup request (usecases-api:1376-1383, :1808-1811; risk RF-R11) | py keeps `sql` + `job_graph` + `job_code` + blob read (:1012, :1041-1042, :1724) | UA065/UA086: 1.35 s vs 1.20 s; UA087: ≥ 0.45 s vs 0.30 s. Decided: interfaces.md §3.3 `stored_recipes` (one request, :2031). |
| **K-WINDOW** window measured per second | per-RTT doubling (latency-throughput:232) | `Window::Bytes` rate = bytes completed in the last second (:346-348) | LT003: 3.3–4 s vs 2.21 s; LT012: 3.1–3.6 s vs 2.1 s; LT053: 3.2–3.6 s vs 2.38 s. Decided: interfaces.md §2.1 `Window::Bytes` (rate over the last rtt) and `PipeOpts` starting window. |
| **K-STRIPE** one connection per pipe | risks-network:22-26 (4 MiB send buffer, 28 MB/s at 150 ms) | `Pipe::new(link: Arc<S>, …)`, `EdgePush` floor 64 MiB (:363, :393) | LT015: 2.8% of 1 GB/s; LJ022: ~75 s vs 2.7 s. Decided: interfaces.md §2.1 "Bulk connections" (k = ⌈BW_p × rtt / 3 MiB⌉) and "Path connections" (:483-484). |
| **K-BLOBBUDGET** blob budgets kept | latency-throughput F7/F24 (:1228, :1245) | `READ_BYTES` 64 MB, `READ_MIN` 256 KB, `UPLOAD_BYTES` per process kept (:1286), against its own `BlobFetch` window (:392) | LT012 store: 5.3 s vs 2.21 s; LT011: 31%; LT010: 15%. Decided: interfaces.md §2.3 `blobs.rs` row ("blob read budgets deleted", :156); the `BlobFetch`/`StorePut` windows of §2.1. |
| **K-FIXEDWIN** fixed count windows | rate × RTT windows (latency-throughput:637, :667, :683, :1147; latency-jobs LJ049, LJ058) | `WorkerBatch` `Count(2)` (:394), `batching.rs` cap `count × concurrency` (:1632), `SqlStream` `Count(8)` (:398), no actor `PipeSend` | LT026: 2 el/s per process (2%); LT028: 29% GPU busy; LT057: 427 calls/s (4.3%); LJ049: 43%; LJ058: 3.6 s vs 0.75 s. Decided: interfaces.md §2.1 links table: `WorkerBatch` `Count(n)`, n = ⌈2 × rate × T_batch⌉ (:500), `SqlStream` `Bytes{floor: 8 MiB}` (:507), `ActorCall` `Bytes` (:504); `batching.rs` keeps `count × concurrency` and prepares the next batch (§7.1 :2710). |
| **K-PACING** no commit pacing | latency-throughput:756, :779; latency-jobs:637-639 | §5.3 step 7 "start step 1 again at once" (:1428) | 25 cycles/s = 2.16M versions a day; 950 MB/s of manifests vs 250 MB/s budget (3.8×). Decided: interfaces.md §5.3 "When a cycle starts" (at once only when something waits, else once per `commit_interval`) and the ≤ 20% coordinator-link budget (§5.2 step 6). |
| **K-INDEX** index deltas | latency-throughput:331; risk R14 (default `num_indices_to_merge` rewrites the last segment) | fixed 65,536, built after the reply on the coordinator (:1274, :1469-1473, :676) | 6,100 req/s; a follow job gets no deltas; tier rewrites 5.9× the coordinator link. Decided: interfaces.md §2.3 `OpCache::index_delta` with `Some(0)` and `merge(k)` tiers ≤ 8 segments (:1215-1220), deltas during the job as `Maintenance::CreateIndex` (§4.2 "Indexes", :2181). |
| **K-BLOBEDGE** blobs never on rows | latency-jobs:116-117, :834-841 | "blob bytes never ride a row message" (:1118) | LJ029 hop: 225 ms vs 150 ms; US039 checkpoint hop 1.5 RTT vs 1 RTT allowed. Decided: interfaces.md §3.1 "Blobs on edges" (≤ 1 MiB on the edge stream, each LJ029 hop ½ RTT, R9-B1, :1935). |
| **K-LEASE** lease size | risks-network:27-29 (lease ≤ ~14 KB after idle); risk R5 (330 B per fragment); latency-throughput:958 | lease with `InputHead.manifest` of leased fragments, no size cap (:1141); `check.rs` reused unchanged (:198) | LT045: lease alone 5 RTT = 750 ms = the whole boot allowance. Decided: interfaces.md §2.2 "Lease size" (≤ 256 KB raw bytes, :923), one message on path connections (§2.1 :483), `LeaseMore` deleted (:743); boot verdicts §9.5 row 1. |
| **K-ACTOR** first actor call | latency-jobs LJ048 | `RELAY_AFTER` 1 s (:100); `actor_open` replies after a poll | C 750 > 600; D 620 > 450. Decided: interfaces.md §3.3 `actor_open` replies once placement picks the node and may carry the first call (:2041). unverified: no LJ048 verdict is restated in §9.4/§9.5 (grep LJ048: one hit). |
| **K-SQLHEAD** no head request for SQL nodes | usecases-storage:1193-1200; latency-jobs:1373-1374 | no such method in §3.3 (:1163-1181); nodes open with LIST + manifest GET | LJ054, LJ057: D 660 > 600; LJ055 cold: C 750/900 > 600. Decided: interfaces.md §2.2 `ControlPlane::head`/`job_status` (:936-937), `CatalogView`; LJ057 C 450 / D 470 from the pinned manifest copy (S7), LJ055 cold C 450 / D 490 with tail prefetch (§9.4). |
| **K-GC** gc file lists | latency-jobs LJ060 | `collect` with no per-version file list (:754); risk R18 cost | C 3.0 s > 600 ms; D 400 > 300 ms. Decided: interfaces.md §2.3 `gc::collect` reads the per-version file list in `table_versions.files` instead of manifests (LJ060, :1375), §4.7 `table_versions` (:2269). |
| **K-EDGEFLOOR** edge floors | latency-throughput:487, :517 | 64 MiB floor on every edge (:393, :1152) | 100 `store=False` edges hold 6.4 GB; 99-way fan-in grants 6.3 GB (17× what the link fills). Decided: interfaces.md §2.1 `Window::Bytes` cap = the node's share of 2·BW·L (`PipeBudget`); the cap wins over the floor (R8-N8, :365-369). |

Gate claims that are themselves wrong under the tolerance: UD072 (usecases-storage:1264-1267) says its 0.45 s rerun misses a 0.40 s gate; allowed is 4 RTT = 0.60 s, so it passes. O7 (rerun 0.45 s) passes the same way.

### 3.3 Risk findings that contradict if. (hard conflicts)

| ID | Risk side | if. side |
|---|---|---|
| K-R1 | risks-lance:48, :136-141: the listing handler exists as `HeadsHandler` (`S/session.rs:155-345`); reuse it | a new `MemoryCommitHandler` (:659-665, :1417). Decided: interfaces.md §2.3 reuses `HeadsHandler`; `MemoryCommitHandler` never written (§7.3, :2770) |
| K-R6 | risks-lance:407-425: `Merge` carries every fragment and conflicts with compaction; op files on existing fragments are `DataReplacement`, new fragments take several files in one `Append` | `PartKind::Merge` for "fields new to the fragment", Append then Merge for appended fragments (:444, :644, :1255, :1259, :1408). Decided: interfaces.md `PartKind` = `Append`, `OpFiles`, `Delete`, `Update` (:595-606); one Lance transaction per cycle, an `Update`, or one `Merge` carrying the whole cycle only when it adds fields; compaction groups never ride a `Merge` (§2.3 `CommitBatch`, :1087-1123) |
| K-R8 / K-UPDATE | risks-lance:471-475; risks-fieldgraph:300-305: an update is a `DataReplacement` in place, a re-append is a Lance `Update` | editable update = Delete part + Append part, Q3 undecided (:1260, :1775-1781). Decided: interfaces.md §8 Q3 (one Lance `Update` version: deletion file ∥ a file of the new rows, keeping `_id` and `_pos`; the in-place `DataReplacement` is not used, :2786), `write_edit` → `PartKind::Update` (:1032) |
| K-R10 | see 3.2 | see 3.2 |
| K-R11 | risks-lance:580-586: restart reads a LIST, then per version a manifest GET (~5 MB at 15k fragments) | "Reads per table: 1, whatever the job's duration" (:1497). Decided: interfaces.md §5.6 coordinator restart step 4 (one LIST from the catalog's last version, then one ranged GET per newer manifest, for every table) and §9.6 (:2971) |
| K-RETRY | risks-lance:648-655: three nested retry layers (object_store 3, AIMD 3, reader 3); fg's own object_store defaults to 10; latency-throughput:1048 wants retries inside `Pipe` | "object_store already retries … no second retry layer is added" (:385). Decided: interfaces.md §2.1 "One retry layer: the `Pipe`" (every configurable lower layer set to 0, :475); Lance's reader keeps 3 hard-coded retries, accepted there |
| K-R14 | risks-lance:718-721: delta needs `Some(0)` | `OptimizeOptions.num_indices_to_merge` default implied (:1274). Decided: interfaces.md §2.3 `OpCache::index_delta` with `num_indices_to_merge: Some(0)` (:1215) |
| K-R15 | risks-lance:723-760: a bloom filter is one 16 KB filter per 8,192-row zone, all tested | LT005 asks for a per-segment membership filter; if. has none, which is right; LT005's fix should be dropped. Decided: op caches keep no filter (§2.3 `OpCache`); for `__fg_id_idx` interfaces.md now adds its own blocked Bloom filter per segment, `IdFilter` (S6, §4.2 "Throughput of the id check"), not Lance's zoned `bloomfilter.rs` |
| K-STRIPE | see 3.2 | see 3.2 |
| K-O1 | risks-fieldgraph:142-148: nodes hold no catalog | `NodeRuntime::new(.., sql: Arc<SqlEngine>)` with `SqlEngine::new(tables, catalog, project)` (:739, :925). Decided: interfaces.md §2.3 `CatalogView` served by node → coordinator `head`/`job_status` (:1334-1335) |
| K-O6 | risks-fieldgraph:250-254 | ":578 `blobs` moved to `LeaseSpec`" but `LeaseSpec` has no `blobs` field (internal inconsistency). Decided: interfaces.md §2.2 `LeaseSpec` has no `blobs` field; blob locations come from the producer's `loc` and the pack writer (§4.4) |
| K-R3 | risks-fieldgraph:316: `Reap::Plain` does not exist; warm reuse stays with `worker_idle` | deletes "`Reap::Plain`-style reaping" (:1738). Decided: interfaces.md §7.3 keeps warm workers ("warm workers kept (s4 §6)", :2763) and `worker_idle` in `NodeOptions` (:1635); the row still names `Reap::Plain`, which risks-fieldgraph:316 says does not exist (wording only) |
| K-R7 | risks-fieldgraph:402, :413: secrets and Value lookups ride the lease | per-batch `ControlPlane::secret` and worker `secret`/`value` requests (:568, :1216, :1533). Decided: interfaces.md §2.2 `LeaseSpec.secrets`/`.values` (:807-811); the node answers the worker from the lease, cached per (job, name) (§6.1, :2549) |
| K-R13 | risks-fieldgraph:487: `jobs.json` holds ids, generations, cancel flags, request hash, appended | `JobEntry` with its plan, rewritten whole (:1234, :1347). Decided: interfaces.md §4.1 append-only `jobs.json` with `JobEntry{.., request, inputs}`, `Ended` and fsynced `Cancelled` lines; the plan is rebuilt from `request` (:2074-2078) |
| K-K6 | risks-fieldgraph:582: `cancelling` must not leak | `jobs.status` gains `cancelling` (:1325) and `fg.jobs` reads the catalog directly (:1594); §6.3 maps only `Job.status` (:1576). Decided: interfaces.md §5.7 step 1 and §2.3 `Fleet` (no `cancelling` status; `running` until `cancelled`, :1355) |
| K-RF8a | risks-fieldgraph:904, :911, :926 | `plan_placement` kept (:907), `batching.rs` reused unchanged (:200), `Config.inflight_batches` 4 kept (:81). Partly decided: `plan_placement` is still kept (:1619) and `inflight_batches 4` stays in `Config` (:88); `batching.rs` is changed (§7.1 :2710), and leases take previous holders (§2.5 :1612). Open: whether keeping `plan_placement` and `inflight_batches` answers RF:904 and RF:926; interfaces.md gives no reason (unverified) |
| K-R4 | risks-fieldgraph:358-363: `DuplicateId` checked before any catalog write | `reserve` comes first on the edit path (:1202-1206); no duplicate check anywhere. Decided: interfaces.md §5.2 step 3 (`DuplicateId` before any write; `reserve` deleted, §9.2 edits take `_pos` from the coordinator's in-memory block) |
| K-FRAG | latency-throughput:53, :208, :1032, :1200 assume 64 MiB files | "no byte limit" on fragments (:1251) while `Config.commit_bytes` 64 MB stays (:81): a 65,536-row fragment of 30 KB rows is ≈ 1.97 GB (decided: fragments up to 2^21 rows with no byte cap, readers use ranged GETs of ≤ 16 MiB, interfaces.md §4.2; latency-throughput.md §2 notes it) |
| K-BLOCK | latency-throughput LT002, LT006, LT054 assume 16 MiB GETs | 4 MB blocks (:401, :1241): LT002 75 GET/s per node, 7,500/s at 100 nodes (decided: 16 MiB blocks, interfaces.md §4.1, K-BLOCK) |

### 3.4 Use cases that contradict if. (design, not time)

| ID | Use-case side | if. side |
|---|---|---|
| K-HIT | hit job writes an `fg.calls` row with `rows_cached` (UA002, US004, UD001:139-142); invariant 39 wants it in Lance before the reply | "a job with nothing uncovered makes no Lance commit" (:1475) while `fg.calls` is Lance (:1596, :1452). Adding the Append beside the tags: 3 RTT = 0.45 s, within 0.60 s allowed. Decided: interfaces.md §5.5 step 5 and §4.6 "calls_recent" (`Maintenance::Records`, a property-only `Append` of no fragments; C 300, D 170, A 0.59 ms, §10 R6-B3) |
| K-BLOB | invariant 47 (UD052, UD053): rows never name an uncommitted blob | `BlobPack` "met when a `blobs.lance` commit has taken that pack" (:1434) can mean the take of §5.3 step 1, before the manifest. Decided: interfaces.md §2.2 `DependsOn::BlobPack` "met when the `blobs.lance` version holding the pack's rows is committed" (:667-670), §4.4 "Ordering" |
| K-US1 | US001 (usecases-streaming:78-87): dependent txn in wave 1, only its manifest after the blobs manifest | the whole part waits for the pack, then 2 steps (:1415-1418, :1432-1435): W = 7, not 6 (US001, US038, US057). Decided: interfaces.md §5.4 one dependency rule (a dependent part's data file is PUT at receipt unless it carries `_cursor`; only its manifest waits, R6-B5), §4.4 "Ordering" (:2209) |
| K-DELORDER | US014 (usecases-streaming:328-330): the Delete of a failed attempt's yields goes after their earlier Append | Deletes first in a cycle (:1406); `FragmentDeletes{fragment: u64}` cannot name a fragment whose id is not yet assigned (:469-481). Decided: interfaces.md §2.3 `DeleteRows::Pos{.., call}` resolved by the coordinator at take over the head and earlier-seq parts of the same cycle (`resolve_deletes`, :1005-1022); `CommitBatch.deletes` merged after the appends (:1123); `FragmentDeletes` is coordinator-only over `FragmentRef` (:621-625) |
| K-CURSOR | US016 (usecases-streaming:366-370), LJ033 (latency-jobs:930-932): an inline cursor part waits for its covering version | "an inline part … needs no wait", filled from the head at receipt (:1389), contradicting §5.4 (:1439, :1447) in if. itself. Decided: interfaces.md §5.2 step 6 (an inline cursor part waits; `_cursor` = the version that met its `DependsOn::Rows`) and §5.4 |
| K-US7 | US045 (usecases-streaming:862-870): wave depth in a loop depends on alternations within one publish | "constant per graph, never per batch" (:1445); mutual `DependsOn::Rows` can deadlock. Decided: interfaces.md §5.4 "Cycles" (R9-N6, R10-N5, :2411; waves removed, per-table versions) |
| K-US9 | US070, UA057: streaming LEFT JOIN on `_parent` of two live sides | `classify` kept from today (C3 fix: set-based) (:744, :1703). Decided: interfaces.md §2.2 `RowKind::ParentEnded` (:914, :948) and §9.7 C3 row (outer joins `monotone: false`, :3017) |
| K-DDP | US026 (usecases-streaming:560-562): the whole DDP group restarts | "only its stages restart elsewhere" (:1484). Decided: interfaces.md §5.6 one recovery path, a whole re-lease of the job (S4), so the DDP group restarts whole |
| K-ADOPT | UC022 (usecases-cluster:458-459): adopt per-node fragment sets | adopts "whole jobs whose home node rejoined" (:1499). Decided: interfaces.md §5.6 "Node rejoin" step 2 (adopt per reported lease of the same node process; a changed `Hello.process_start` adopts nothing) and restart step 8 |
| K-LOCAL | UC069 (usecases-cluster:1264): leases go to the nodes that ran them last | `fragment_leases` = `fib(id) % count` (:908). Decided: interfaces.md §2.5 `partition_leases` with previous holders (invariant 51, :1612-1616), §5.8 |
| K-REUSE | UC050 (usecases-cluster:931-932): per-lease `python -c` is slow; UC078 (:1472-1473): `batching.rs:111-113` text must change | `env.rs`, `batching.rs` reused unchanged (:194, :200, :1685). Decided: interfaces.md §7.1 "reused with small changes" (`.fg-ready` per lock digest, ENOSPC text, :2710) |
| K-PROGRESS | UC002 (usecases-cluster:72-74): another process reads counters ≤ 200 ms old | progress written only at job end (:1464), kept in memory (:1579). Decided: interfaces.md §5.3 test mode writes `job_graphs.progress` in the commit's transaction (:2398) |
| K-IDXJOIN | UC004 (usecases-cluster:107): page lookups pushed at join | Q10 (b) pushes only to nodes with a recent lease (:1828). Decided: interfaces.md §4.2 "Indexes" (newest `IndexPages` pushed at join and beside each lease; §9.5 row 1, R9-N3) |
| K-UD8 | UD066 (usecases-storage:1148): compaction every 64 commits while a job writes | a job's fragments are owned by their writer until the lease ends (:1413); compaction runs after the reply (:1473). Decided: interfaces.md §4.2 "Compaction" rules 1-4 (a running job's covered, closed fragments are compacted; groups ride the next `Update` cycle; the "not final" clause removed, R10-B1) |
| K-DUPID | UD079 (usecases-storage:1381), UA006: check each publish's `_id`s against the job's earlier ones | "nothing is kept per row" (:1372). Decided: interfaces.md §5.2 step 3 (id tail, `IdFilter`, `IdPages`, `DuplicateId`) and §4.2 "Ids and upserts" |
| K-BUFFER | UD077 (usecases-storage:1342), US050, UC007: nodes buffer publishes within the disk budget | Q8 keeps unacked publishes in memory (:1806-1814). Decided: interfaces.md §2.1 "Publish link" (unacked publishes in the node's spill within its disk budget; writers pause when full, :478) |
| K-VERSIONS | UD037: edits appear in `fg.versions` with `job` NULL | `table_versions` written only in the job-end transaction (:1322). Decided: interfaces.md §4.7 `table_versions` (a row on every coordinator commit, edit with `job` NULL, :2269) |
| K-CACHEDEL | UD014:351: cache entries deleted by `__fg_key IN` | §4.3 says so (:1277), but Delete parts are node-resolved offsets and `DeleteRows` has no key variant (:479-481, :621): internal inconsistency. Decided: interfaces.md `DeleteRows::Keys` (:1020), resolved by the coordinator at take (`resolve_deletes`) |
| K-GCQUEUE | §5.3 step 5 "edits, drop, gc and compaction all run on the coordinator" so conflicts come only from outside writers (UD040–UD045) | `gc::collect` and `gc::drop_table` commit directly, outside the per-table queue (:754-755). Decided: interfaces.md §2.3 `collect` and `drop_plan` return `CommitBatch`es for the queue (:1373-1384) |
| K-NODESQL | UD036, UD068, UD070: node-side SQL | `NodeRuntime` takes an `SqlEngine` that needs a `Catalog`, which lives only beside the coordinator (:739, :925, :1236). Decided: interfaces.md §2.3 `CatalogView` (:1334-1335) |
| K-SMALL | UA025 timeout: a hang holds up no other row (usecases-api:583-586) vs `Count(2)` (:394). UA044/UA051: `declare` returns the kind (usecases-api:950-951) vs `()` (:855, :1016). UA049: `index=` rides the run request (usecases-api:93-99) vs its own `set_index` request (:1017, :1544). UA083: `del t[col]` sends nothing, the next run records it (usecases-api:1730-1731) vs `delete_recipe` request (:1570). UA091: client keeps the uploaded-hash record (usecases-api:1877-1879) vs "the coordinator's record lacks the hash" (:1198). UC073: no new status value (usecases-cluster:1367-1368) vs `cancelling` (:1325). UC077: rows from a data node vs `ProjectHost::graph(job, rows)` (:867). LJ016: each node publishes inline (latency-jobs:513-515) vs cells pushed to the fragment owner first (:1258), +½ hop, within tolerance. LJ002: `fg.calls` in the outputs' wave (latency-jobs:183-184) vs "a call's end" is a dependent part (:1441). Decided: interfaces.md §9.1 K-SMALL row: UA025 `WorkerBatch` `Count(1)` with `timeout=` ("Stage loop"); UA044/UA051 `declare` replies `()` (§3.3, the case's wish not taken); UA049 `index=` in `declare`/`RunRequest`, `set_index` deleted; UA083 `Table.__delitem__` calls `delete_recipe` at once (§9.1 "Python"); UA091 client record (§2.7 :1811); UC073 no new status (§5.7); UC077 data-node sampling (§3.3); LJ016 each op's node writes its own op file (§4.2 "Who writes"); LJ002 `fg.calls` rows ride with the outputs, only a call's end record is dependent (§9.1 "Python" last sentence, which still says "wave", although waves are removed). |

---

## 4. Interface items no case uses

Note: each item below is kept with its caller or deleted in interfaces.md (index §9.1, rows "§4.1 unused items" and "§4.2 replaced items"; deletions §7.3). Each row ends with "Decided:" and the section, checked against interfaces.md as of 2026-11-25 after reviews 9-10; line numbers "(:n)" in the item column point into the first version of interfaces.md.

Method: every name that if. §2–§4 declares (`fn`, `struct`, `enum`, `trait` names of §2; the messages of §3.2; the request methods of §3.3; the catalog tables of §4.7; the store paths and tags of §4.1–§4.5) was grep-counted in section 1 of this file (tables 1.1–1.9), and the use-case and latency files were grepped for the enum variants. Section 4.1 lists the names with zero hits. Section 4.2 lists items that cases do use today but that a gap or conflict of sections 2–3 replaces.

### 4.1 Items no case uses

| Item (if. line) | Verdict |
|---|---|
| `Resume::RewindStart` (:820) | delete: no case or latency file names it (grep: 0); `Rewind{to}` with the first yield covers it. unverified: whether today's `continuation` (`E/stages/stream.rs:966-1055`) needs the distinction. Decided: deleted, `Rewind{first yield}` (interfaces.md :1476, §7.3 :2772) |
| `Trigger::OrderedPart`, `Trigger::StreamEnded`, `Trigger::JobEnd` (:1002) | delete: no case names them (grep: 0); ordered parts use `DependsOn`, a stream end closes its fragment (`FragmentClosed`), job end is `NodePublisher::end(lease_done)`. Keep only if `E/commit.rs` `When` shows a case they serve. Decided: deleted (interfaces.md §7.3 :2772); `Trigger` now holds `Interval`, `ReaderWaits`, `Idle`, `SlowRow`, `BlobPack` and the others of §2.6 (:1779-1784) |
| `LeaseEnd` (`Done`, `Cancelled`, `Moved`) (:939) | no case; keep only if the DDP gap (UC014: stop surviving ranks by a new generation) uses `Moved`. Decided: kept; a node running an older generation ends it with `LeaseEnd::Moved` (interfaces.md §5.6 re-lease step 2, §2.6 :1643-1645) |
| `WorkerPool::code_version` (:958) | delete: no case; op keys come from py `op_key`. Decided: deleted (interfaces.md §7.3 :2772) |
| `WorkerPool::discard`, `Discard` message (:960, :1148) | no case; keep only for CUDA handle release (`docs/features/transport.md`). Decided: kept (interfaces.md §9.1 "§4.1 unused items" row, §2.6) |
| `index_ids` (:635) | no case names it; keep: `__fg_id_idx` past 50k rows (§4.2) is a feature and the K-EDIT coordinator route needs it. Decided: kept; `__fg_id_idx` with `IdFilter` per segment (interfaces.md §2.3 `tables/indexes.rs`, :146; §5.2 step 3) |
| `IndexKind::Zone`, `IndexKind::BTree` (:637) | not named, but `index=` (UA049, UD064) needs both; keep. Decided: kept (`__fg_btree_<c>`, `__fg_zone_<c>`, interfaces.md :146; §4.2 "Indexes", R8-N9) |
| `Order::Any` (:629) | no case; keep as the default scan order. Open: interfaces.md does not restate it (unverified) |
| `Kind::Fresh` (:943) | no case names it; it is the default row kind; keep. Decided: kept as `RowKind::Fresh` (interfaces.md :907, :914) |
| `ProjectHost::table_version`, `table_kind`, `table_uri` (:868-870); `Backend.table_version`, `table_kind`, `table_uri`, `store_uri`, `settle_uploads` (:1035-1037, :1046-1047); requests `table_version`, `table_kind`, `table_uri`, `store_uri` (:1193-1194); data node `settle` (:1200) | no case, no §6 feature row. unverified: which py module calls them; `grep` over `python/fieldgraph/` settles it. Delete the ones nothing calls. Decided: `table_version`, `table_uri` deleted (interfaces.md §3.3 :2037, §2.7 :1837); `table_kind`, `store_uri`, `settle_uploads`, data node `settle` kept with callers (§9.1 "§4.1 unused items" row) |
| node → coordinator `ready` (:1168), `project_store` (:1174) | no case. unverified: their callers in `N/node.rs`; delete if none. Decided: kept with callers (interfaces.md §9.1 "§4.1 unused items" row) |
| client → coordinator `use_store` (:1187), `register_worker` (:1192) | no case; `register_worker` duplicates node → coordinator `worker` (:1171). unverified: `fg` CLI callers. Decided: kept with callers (interfaces.md §9.1 "§4.1 unused items" row) |
| data node `actor_stop`, `actor_flush`, `actor_detach` (:1200) | no case names the requests, but `Actor.stop` and the context manager (§6.3, F5c.8) need them; keep. Decided: kept (interfaces.md §3.3 client → data node, :2039) |
| catalog `identities` (:1334) | written at job end (§5.5 step 5) with no reader in any case. unverified: whether planning reads it (`C/coordinator.rs`); delete if not. Decided: kept with readers (interfaces.md §9.1 "§4.1 unused items" row, §4.7) |
| catalog `declared` (:1345) | no case. unverified: reader in `C/`; delete if none. Decided: kept with readers (interfaces.md §9.1 "§4.1 unused items" row, §4.7) |
| catalog `projects` (:1320), `counters` (:1319) | no case; `projects` backs `fg.projects` only through `Fleet`. Keep `counters` if the UD015 tombstone counter goes there. Decided: both kept; `counters` holds the tombstone, `pos` and `generation` counters (interfaces.md §4.7 "Counters", :1416) |
| `fgref.<hex>.<ver>` tags (:1295) | no case; keep: stored views as position references are a feature (design §8). Decided: kept; `tag_move` serves `fgref.*` (interfaces.md :992) |
| `Log` message (:1139) | no case names the message; keep: `fg.logs` rows come from it. Open: not checked against interfaces.md §3.2 (unverified) |
| `SqlRows`, `Request`, `Reply`, `Release`, `Unref` (:1143-1147) | not named by cases; transport plumbing behind `SqlStream`, every request and shm; keep. Decided: `SqlRows` kept (interfaces.md §3.2 :1966); the others unverified |
| `diagram::merge` (:827), `referenced_tables` (:747), `PipeSend::retryable`, `Pipe::drain` (:340, :372), `Store::cache_uri`/`system_uri`/`blobs_uri` (:591-593), `BlockCache::wrap` (:703), `CatalogTx::insert_job`, `Catalog::begin` (:712, :725), `ProjectHost::finish` (:840) | internal helpers on the path of named items; keep. Unchanged by reviews 9-10 (not rechecked one by one) |
| `GraphIndex::op_of`, `table_of`, `column_of`, `producers`, `shape` (:768-774); `StageSpec`, `Output`, `Outlets` (:966-979); `EdgeId`, `Msg` (:942-946); `FileRef`, `WireDataFile`, `PosRange` (:448-493); `CoordLink` (:919); `WorkerPool::call_rows`, `call_expand`, `start_stream` (:952-957) | named by no case row, but they are the types and calls behind cited items (`RowOp`, `Push`, `Publish.ranges`, `ControlPlane`); keep. Unchanged by reviews 9-10 (not rechecked one by one); `FileRef` now also carries `pos` bounds (interfaces.md :619) |

### 4.2 Items cases use today that sections 2–3 replace

| Item (if. line) | Used by | Replaced by |
|---|---|---|
| `legacy_op_key`, `legacy_key_base`, `legacy_key_rest`, `RunRequest.keys_v2`, catalog `kept_calls` (:575-576, :1344) | UA070, UD060 (through `latest_call`) | nothing: old-store code (K-OLD). Decided: deleted (interfaces.md §2.2 graph types, §7.3) |
| contract 5 refusal (§8 Q1), `DROP TABLE` migration, §5.6 step-back loop (:594, :1226, :1349, :1496, :1756-1765) | store and catalog open (UC003, UC021, US050) | nothing (K-OLD). Decided: deleted (interfaces.md §2.3 `write_contract`, §4.7, §5.6 restart step 4, §8 Q1, §7.3) |
| `MemoryCommitHandler` (:659-665) | UD001, UD038, LJ002 | existing `HeadsHandler` (K-R1). Decided: interfaces.md §2.3, §7.3 |
| `PartKind::Merge`, `CommitBatch.merges` (:444, :644) | UA001, UD002, UD004, LJ002 | `DataReplacement` per op field set, or op files inside the `Append` (K-R6). Decided differently: `PartKind::OpFiles` and `Append`, all merged into one `Update` (or one `Merge` when fields are new) per cycle; no `DataReplacement` (interfaces.md §2.2 :595-606, §2.3 `CommitBatch`) |
| Delete + Append for an editable update (:1260, Q3) | UA044, UD027, LJ051 | `PartKind::Update` / `DataReplacement` (K-UPDATE). Decided: `PartKind::Update`, one Lance `Update` version (interfaces.md §8 Q3, `write_edit`) |
| `ControlPlane::reserve`, `ProjectHost::reserve`, node → coordinator `reserve` (:567, :860, :1178); data node `append`/`update`/`delete` route (:1202-1208) | UA028, UA042, US043, US046, UD026, LT004, LJ012 | client → coordinator edits with rows inline (K-EDIT). Decided: interfaces.md §3.3 edit rows, `ProjectHost::edit`, §9.2; `reserve` deleted (§7.3) |
| `Tables::tag_move` for job tags; §5.5 step 4 tag `update` on failure (:608, :1458) | UD031 (literal tags) | for job tags: the coordinator PUTs and deletes the tag file (K-R10); `tag_move` stays for `fgref.*` and `literal-*`. Decided: `Tables::tag_put`/`tag_delete` (interfaces.md :990-991); `tag_move` is commented "fgref.* only" (:992) while `sync_literal` moves `literal-<hash24>` (:1039): see the consistency pass |
| `Tables::tag_create` through Lance `create` (:607, :1292) | UD038, LJ006, LJ026 | coordinator PUT of `_refs/tags/<job>.json` (K-R10). Decided: `Tables::tag_put` (interfaces.md :990), §4.5 |
| `WorkerPool::call_costs` and the `Costs` batch mode (:954) | UA020 | costs in the same reply (risks-fieldgraph:723). Decided: `call_costs` deleted (interfaces.md §7.3 :2772); costs come in the rows reply |
| `ControlPlane::secret`, worker `secret`/`value` requests (:568, :1216) | UA041, UC064 | `LeaseSpec.secrets` and Value blob names in the lease (K-R7). Decided: interfaces.md §2.2 `LeaseSpec.secrets`/`.values` |
| `SqlEngine::new(tables, catalog, project)` on nodes (:739, :925) | UD068, LJ054 | a `CatalogView` served by node → coordinator `head`/`job_status` (K-O1, K-NODESQL). Decided: interfaces.md §2.3 `CatalogView` |
| `ProjectHost::draw`/`graph(job, rows)` sampling, slice evaluation in `plan` (:866-867, :1551) | UA069, UA081, UC077 | data-node sampling and node-side slices (K-COORDREAD). Decided: interfaces.md §3.3 `draw`, `graph`; §2.5 `plan.rs` |
| `Window::Bytes` per-second rate (:346-348) | LT003, LT012, LT053 | per-RTT rate (K-WINDOW). Decided: interfaces.md §2.1 `Window::Bytes` |
| `Count(SQL_WINDOW)` for `SqlStream` (:398) | LJ058 | `Window::Bytes` (K-FIXEDWIN). Decided: interfaces.md §2.1 `SqlStream` row (`SQL_WINDOW` deleted) |
| `READ_BYTES`, `READ_MIN`, per-process `UPLOAD_BYTES` (:1286) | LT010–LT012, LT052 | the `BlobFetch`/`StorePut` windows (K-BLOBBUDGET). Decided: interfaces.md §2.3 `blobs.rs` row (budgets deleted) |
| `jobs.json` `JobEntry` with its plan (:1234) | UC022, UC071 | ids, generations, cancel flags, request hash, appended (K-R13). Decided: interfaces.md §4.1 append-only `JobEntry{.., request, inputs}` (the whole `RunRequest`, not a hash) |
| `env.rs`, `batching.rs`, `check.rs`, `Config.inflight_batches` reused unchanged (:81, :194, :198, :200) | UC050, UC078, LT029, LT045 | changed files (K-REUSE, K-RF8a). Partly decided: `env.rs`, `check.rs`, `batching.rs` reused with small changes (interfaces.md §7.1); `Config.inflight_batches` 4 still kept (:88) |

## Consistency pass 2026-11-25

Aligned with interfaces.md and redesign-requests.md (README "Which file wins"):

- §1, §2, §3, §4: one note each that the statuses, gaps, conflicts and unused items were taken against the first interfaces.md and are decided in interfaces.md §9.1 (verdicts in redesign-requests.md §6g); "(:n)" line numbers point into that first version.
- §1 rows UA036, UC067, LJ024, LJ026, LJ031, LJ033, LJ035, FRI Lance limits: per-cycle `Merge` and the separate tag wave marked superseded (one `Append`, `DataReplacement` per field set, tags ∥ last manifest).
- §1 rows US022, UC073, F5c.5: no `cancelling` status (interfaces.md §4.7, §5.7).
- §1 rows LT003, LT045 and §2.7 `check.rs`: kernel-setting checks turned into reports only (invariant 45); LT045 points to leases ≤ 14 KB.
- §1 row UD067, §3.3 K-FRAG, K-BLOCK: fragment size (up to 2^21 rows, no byte cap, ≤ 541 per 1B rows) and 16 MiB blocks.
- §2.2 `DependsOn`: `Merge` parts replaced by DataReplacement/Append parts.
- Left as is: the K-SMALL row of §3.4 (UA083 `del t[col]` is still being decided in interfaces.md).

## Consistency pass after reviews 5 and 6 (2026-11-25)

Statuses stay as taken against the first interfaces.md; the decisions are in interfaces.md §9.1, §9.4 and its §10 entry for reviews 5-6. Mechanisms named in this file that changed:

- Every cycle of a table is one Lance transaction: an `Update`, or one `Merge` carrying the whole cycle when it adds fields. The per-field-set `DataReplacement`, the once-per-op `add_columns` and the second transaction are gone (rows above that name them, and the §2.2 `DependsOn` note, read "one `Update`"). A type change (UD006) is `Maintenance::Widen`, a file on every fragment; a struct's new child needs no rewrite.
- US084: parts of a fenced generation are acked None and the whole job is re-leased from committed state (interfaces.md §5.6, reviews 7-8; `Peers.moved` removed).
- LJ015: no coordinator route for cells; the edit-written input rows ride the lease (C 1,350 / D 1,190). LJ055: lookups stay on the data node with prefetched file tails (C 450 / D 490). LJ057: the data node maps (job, table) → version from `Committed`, a miss goes to `head` (C 600 / D 490). LJ044: the notice goes after the edit's commit (825 / 305).
- LT017 and every `Bounded` edge across nodes are striped on bulk connections (interfaces.md §2.1).

## Consistency pass after reviews 9 and 10 (2026-11-25)

Every table row of §1.1-§1.9 was checked again against interfaces.md (review-9 N4); the §1.9 prose "Covered (…)" list was not. A name counts only if the body of interfaces.md (before §10) defines or uses it as a current item. interfaces.md was being edited during this pass (3,241 → 3,275 lines), so some "(:n)" cites can be off by a few lines; the section cites hold.

Counts per subsection, before → after (covered / partly / missing):

| Subsection | Before | After |
|---|---|---|
| §1.1 UA | 59 / 31 / 1 | 87 / 4 / 0 (UA057 settled after the list below was fixed) |
| §1.2 US | 41 / 47 / 4 | 81 / 11 / 0 (US070 settled) |
| §1.3 UD | 29 / 47 / 4 | 73 / 7 / 0 (UD042 settled) |
| §1.4 UC | 40 / 44 / 0 | 79 / 5 / 0 (UC078 settled) |
| §1.5 LJ | 28 / 35 / 0 stated (rows: 29 / 34 / 0) | 58 / 5 / 0 |
| §1.6 LT | 24 / 36 / 1 | 57 / 4 / 0 |
| §1.7 F5 | 80 / 28 / 5 | 94 / 19 / 0 |
| §1.8 bugs (no Totals line before) | 7 / 21 / 32 | 27 / 17 / 16 |
| §1.9 invariant table (35 rows) | 0 / 32 / 3 | 24 / 11 / 0 |

Names replaced in §1 (old → current, interfaces.md section):

- `PartKind::Merge`, `PartKind::DataReplacement`, `CommitBatch.merges`, `Committer::kinds` → `PartKind::{Append, OpFiles, Delete, Update}`, one Lance transaction per table per cycle (`Update`, or `Merge` when it adds fields) (§2.2, §2.3 `CommitBatch`, §5.3).
- `MemoryCommitHandler` → `HeadsHandler` (§2.3). `Tables::tag_create` → `Tables::tag_put` (§2.3, §4.5).
- `DeleteRows::CallAfter` → `DeleteRows::Pos`; node offsets → coordinator `resolve_deletes` at take; 1→N Delete + Append → `DeleteRows::Pos` in one `Update` part (§2.3, §4.2 "1→N children").
- `ControlPlane::reserve` and the data-node edit routes → client → coordinator `append`/`update`/`delete`, `ProjectHost::edit`, `write_edit` (§3.3, §9.2). `ControlPlane::secret` → `LeaseSpec.secrets` (§2.2).
- `fragment_leases` → `partition_leases` (§2.5, §5.8). `reserve_positions` → `Catalog::reserve_block`.
- `set_index` → `index=` on `declare`/`RunRequest`, `drop_index` (§3.3). `drop_table` → `drop`, `gc::drop_plan`. `gc(now)` → `gc(target)`.
- `Catalog::recipes` + `Backend.sql`/`job_graph`/`job_code` → `stored_recipes` (§3.3). `Backend.put_blob_bytes` → `upload_bundle`.
- `WorkerPool::call_costs` → costs in the rows reply. `Count(2)` → `Count(n)`, and `Count(1)` with `timeout=` (§2.1). `SqlStream` `Count(8)` → `Bytes{floor: 8 MiB}`.
- `Kind::*` → `RowKind::*` (§2.2). `cancelling` → no such status (§5.7). `kept_calls`, `legacy_*` → removed (§2.2). `READ_BYTES`, `READ_MIN`, `UPLOAD_BYTES` → deleted (§2.3). 4 MB blocks → 16 MiB (§2.3).
- Section renumbers: §5.5 step 4/7 → steps 5/8; §5.2 step 4 → step 6; "§5.3 step 0" (did not exist) → §5.3 step 4.

Other changes: the note at the top of §1 is replaced by one line. §1.5's first-version path arithmetic (txn PUT then manifest, k kinds in sequence) is replaced by the current rules. §1.8 gains a Totals line. In §2-§4 each item ends with "Decided: interfaces.md §x", or "Decided otherwise" where interfaces.md chose another way (socket buffers unset; `declare` replies `()`; per-field-set `DataReplacement` replaced by one transaction per cycle).

Still open in §2-§4:
- The bundle record is not dropped after a refused run (§2.3 "Bundle").
- K-RF8a: `plan_placement` and `Config.inflight_batches` 4 stay with no stated reason.
- `Order::Any`, `Log`, and the transport plumbing types of §4.1 were not rechecked.

Inconsistencies found inside interfaces.md. Line numbers are from one snapshot (3,275 lines); the quoted phrase finds each one if the file moves:

- :601 "Deletion offsets only": the `PartKind::Delete` doc. `FragmentDeletes` is coordinator-only, "no node sends offsets" (:621-623).
- :1037 "in parallel with the transaction PUT": `write_edit`. No txn file is written (S11, §2.3).
- :1919 "`Committed.fragments`/`rows`/`schema`/`blobs`": §3.1 "Control body". `Committed.blobs` was removed (§4.4, :2213).
- :1568 "one `fg.calls` Append": `Planned.work` for a hit-only job. §5.5 step 5 uses `Maintenance::Records`.
- :2858 "outputs' wave": §9.1 "Python". Waves were removed (S1).
- :2858 "at the first batch" against :3028 (§9.7 "C8" row): §9.1 checks the int range at the first batch; the §9.7 rule raises only at the batch that holds the value.
- :2665 `Kind::Deleted` and :2839 `Kind::ParentEnded`: the type is `RowKind` (:914).
- :2537 "Stream, Reduce, Value, RowStream, ExpandStream" against :1727-1728 "Stream, Reduce, Value, Source, ExpandStream": two `StreamOp` variant lists.
- :1775 `NodePublisher::drop_after(&self, call, pos)` and :1798 `drop_after(ctx, table, call, pos) -> Result<Part>`: two functions of one name and different signatures (possibly two layers; unverified).
- :565 "(§4.2 "Ids and upserts")": a 1→N parent's old children are under §4.2 "1→N children".
- :124 and :1475 `ReadOrder` against :2725 "arrival-order": `ReadOrder` is still listed while §7.2 drops the arrival-order fallback.
- :1232 `FragKey { Id(u64), Path(String) }`: lease and plan coverage carry only `Vec<u64>` (:788), so external file paths cannot reach them.
- :1147 `Overwrite(SchemaRef)` cites UD043 (`cache:<op>`); :1385 "a durable tombstone increment, then a `Delete` of every fragment" is the cache-drop path.
- :1683 "only the lease's own generations": the `Inbox` check, while rebalance and re-lease give producers new generations (§5.8, §5.6).
- :1686 "compares a parent's child `_id` set and restarts": the `Inbox` against §5.6 "no rewind message exists" and the whole re-lease.
- :1282 "ENOSPC counts as budget full: writers pause" against :541 "A lease-level failure (env build, ENOSPC, …): the job ends `failed`".
- :2515 "the catalog `leases` rows" and :2521 "status `moved`" against :2293 (`leases` not created) and §7.3.
- :1598 `Recovered.seqs` is still defined (now one highest committed seq per (job, generation, table)); the §10 S3 entry (:3178) lists `Recovered.seqs` as removed.
- :993 "fgref.* only" (`tag_move`) against :1045 and :2235: `sync_literal` moves `literal-<hash24>`.
- :1386 "no commit" for a dropped job id against :1028 `Job(String)` "a dropped job's rows (UD042)".
- :2231 "Today's naming is kept (`Tables::tag`": the method is `Tables::tag_put` (:990).
- :2688 "passed through to workers": the memory variables; the feature says they are stripped (notes-digest F5h.4).
- :968 "contract 4 as today": the layout changes (`blobs.lance` loses `bytes`, `logs/` goes, §4.1, §4.4) while the contract number stays.
- :1442-1457: `PlanError` case-ID comments are swapped or off:
  - `RefreshNotRun` UA061 → UA068.
  - `KeepAndRefresh` UA070 → UA071.
  - `ViewColumn` UA047 → UA058.
  - `WriterTypes` UA058 → UA047.
  - `PackageNotLocked` UA071 → UA090.
  - `EndlessWriterFirst` US027 → US074.
  - `ExternalUnversioned` and `ExternalDeletes` UD072 and UD073 are swapped.
- :949 "streaming LEFT JOIN on `_parent`" against :1352 and :3023 "never pick": outer joins never use the streaming pair (UA057, US070 partly).
- :475 "One retry layer: the `Pipe`" and, in the same bullet, "Lance's reader keeps its hard-coded 3 retries … that is accepted": "one layer" holds only for the configurable layers (LT051 partly).
- :2763 `Reap::Plain`: §7.3 still names it; risks-fieldgraph:316 says it does not exist.
- :2138 and :3043 "FRI 25": used for compaction carrying op files; FRI 25 is "params switching back".
- :1146 `DropColumns(Vec` cites UA054, the params switch-back case.
- :1618 "Kept (risks-fieldgraph:904)": `plan_placement`; RF:904 is now another row (the GPU placement row is RF:914).
- §8 Q18 re-derives the LJ040 after-idle allowance (3,000) from the after-idle floor, outside the owner's gate × 1.2 rule (LJ040 partly).

Resolved in interfaces.md after this list was written (same day): every item above except two. `PartKind::Delete` (PosRange); `write_edit` (no txn PUT); control body (`index_section`); hit-only job (`Maintenance::Records`); "outputs' wave"; C8 (every value); `RowKind::`; one `StreamOp` list; `drop_after` (one rule, two entry points); the "1→N children" cite; `ReadOrder` (kept: `Arrival` is the `UNION ALL` order, not the removed fallback); `Overwrite`/UD043; `Inbox` (no child-set restart; rebalance generations); ENOSPC (pause at budget, fail on a real ENOSPC, 10% rule); catalog `leases` kept (the kept tests read it); `Recovered.publishes`; `tag_move`; drop job (`DeleteRows::Job` on `fg.*`); `Tables::tag_put`; memory variables (stripped); `PlanError` ids; the LEFT JOIN rule (same job's 1→N output streams); retry wording; `Reap::Plain`; FRI 2 for compaction; `DropColumns` cite; RF:914; LJ040 (recorded limit, gate not re-derived). Still open: `FragKey::Path` (UD072, no lease field for external files) and "contract 4", which stays by owner decision (README "Old data", K-OLD: no compatibility code and no refusal of old stores).

This section replaces the older notes above that say the statuses are "as taken against the first interfaces.md". The §1.9 prose "Covered (…)" list was not re-checked in this pass; only its R6 parenthetical was updated.
