//! System-op scheduling (core-model §1 and §2 "Compaction"). After each round, every table it
//! advanced is checked: `compact::plan` over its live files at its head, leaving out the fragments
//! an open lease writes cells for (a lease over a whole table holds all of them). A group of at
//! least `AT` fragments, or one fragment whose runs need folding, runs as its own job
//! `compact <table>`: one `Work::System(Compact)` lease. It names no workers, so it takes no user
//! capacity, and at most `SLOTS` system leases run per node, so it never waits for user work
//! either. The round that commits its part retires the group's fragments and their cell runs.
//! A table whose last compaction failed gets no other on its own, so none retries every round.
//! `drop cache:<op>` retires that op's cell runs too, at a new version of each table holding them.

use crate::intake::{Pending, StreamId};
use crate::{Run, Shared, blocks::IdGrant, facts, jobs::now};
use arrow_array::RecordBatch;
use arrow_schema::DataType;
use fg_model::ids::JobId;
use fg_model::ids::{FileId, TableId};
use fg_model::lease::{Lease, SystemOp, Work};
use fg_model::record::{File, Job, JobState, Query, TableKind, VersionKind};
use fg_model::rpc::Rpc;
use fg_model::{Error, Result};
use fg_store::catalog::{Advance, RoundRecord};
use fg_store::{compact, index};
use std::collections::HashMap;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Instant;

/// Small fragments a group needs before compacting it is worth a lease.
pub const AT: usize = 8;
/// System leases at once, per node.
pub const SLOTS: usize = 1;

impl Shared {
    /// Leases a compaction of each of `tables` that is worth one. A failed check leaves the table
    /// as it is; the next round that advances it checks again.
    pub(crate) async fn maintain(self: &Arc<Self>, tables: BTreeSet<TableId>) {
        for t in tables {
            let _ = self.compact(t).await;
        }
    }

    async fn compact(self: &Arc<Self>, t: TableId) -> Result<()> {
        // Under t's lock: two checks never both lease, and no round commits between read and lease.
        let _t = self.locks.lock([t]).await;
        let Some(held) = self.held(t) else { return Ok(()) };
        let Some(head) = self.catalog.head(t).await? else { return Ok(()) };
        let files = self.catalog.files(t, head).await?;
        let free: Vec<File> = files.iter().filter(|f| !held.contains(&f.fragment)).cloned().collect();
        let Some(table) = self.catalog.tables().await?.into_iter().find(|x| x.id == t) else { return Ok(()) };
        // A failed compaction is not tried again on its own: it stays failed in `fg.jobs`, once.
        let q = fg_model::record::Query {
            filter: Some("name = ?".into()),
            binds: vec![format!("compact {}", table.name).into()],
            order: Some("submitted DESC".into()),
            limit: Some(1),
        };
        if self.catalog.rows::<Job>(q).await?.first().is_some_and(|j| j.status == JobState::Failed) {
            return Ok(());
        }
        let index: Vec<String> = serde_json::from_str(&table.index_cols).unwrap_or_default();
        let worth = |g: &Vec<FileId>| g.len() >= AT || g.len() == 1;
        let group = compact::plan(&free, 0).into_iter().find(worth);
        // Rows written before `index=` was set: rewritten with their index runs, as a compaction.
        // Only columns typed and indexable are leased, so no compaction fails and retries.
        let types = if index.is_empty() { BTreeMap::new() } else { self.types(t).await? };
        let typed =
            |c: &String| types.get(c).cloned().flatten().is_some_and(|t| index::indexable(&t).is_ok());
        let index: Vec<String> = index.into_iter().filter(typed).collect();
        let stored: BTreeSet<String> = types
            .keys()
            .filter(|c| !files.iter().any(|f| f.column_name.as_ref() == Some(*c)))
            .cloned()
            .collect();
        let Some(fragments) = group.or_else(|| unindexed(&free, &index, &stored)) else { return Ok(()) };
        let job = self.blocks.job().await?;
        let record = Job {
            id: job,
            name: Some(format!("compact {}", table.name)),
            status: JobState::Running,
            submitted: now(),
            started: Some(now()),
            finished: None,
            git_commit: None,
            git_dirty_hash: None,
            bundle: None,
            client_host: None,
            pinned: false,
            project_id: table.project_id,
            ir: None,
            targets: serde_json::json!([table.name]).to_string(),
            inputs: "[]".into(),
            options: "{}".into(),
            workers: "[]".into(),
            error: None,
        };
        self.catalog.put_job(&record).await?;
        let (generation, mut ids) = (self.blocks.generation().await?, IdGrant::default());
        let first = self.blocks.ids(&mut ids).await?;
        let mut lease = Lease::new(job, generation, t, Work::System(SystemOp::Compact { fragments }), first);
        lease.heads = vec![(table.name, t, Some(head))];
        lease.lance = facts::lance(&self.catalog, &lease.heads).await?;
        lease.options.index = index;
        (lease.state.files, lease.ttl_ms) = (files, self.config.lease_ttl.as_millis() as u64);
        self.jobs.begin(job);
        let (counts, ops, meters, since) =
            (Default::default(), Default::default(), Default::default(), Instant::now());
        self.runs.lock().unwrap().insert(job, Run { record, counts, open: 1, ops, since, meters });
        self.intake.lock().unwrap().lease(generation, job, ids);
        self.grant_group(vec![lease]).await;
        Ok(())
    }

    /// Records `index=` of table `name` and indexes its rows; an empty list keeps the recorded
    /// one. Each column is a stored one, a recipe's, or one of `rows` (which define the table), so a bad column fails
    /// here, before any work. A table with no columns yet takes the list as it is.
    pub(crate) async fn index(
        self: &Arc<Self>,
        name: &str,
        index: &[String],
        rows: &[RecordBatch],
    ) -> Result<()> {
        if index.is_empty() {
            return Ok(());
        }
        let t = match rows.is_empty() {
            true => self.catalog.table_id(name).await?,
            false => Some(self.catalog.table(name, TableKind::Editable).await?),
        };
        let Some(mut table) = self.catalog.tables().await?.into_iter().find(|x| Some(x.id) == t) else {
            return Ok(());
        };
        let mut types = self.types(table.id).await?;
        for b in rows {
            types.extend(b.schema().fields().iter().map(|f| (f.name().clone(), Some(f.data_type().clone()))));
        }
        for c in index {
            match types.get(c) {
                None if !types.is_empty() => {
                    let have: Vec<&String> = types.keys().collect();
                    let why =
                        format!("index= names {c:?}, which table {name:?} does not have (it has {have:?})");
                    return Err(Error::Invalid(why));
                }
                Some(Some(t)) => index::indexable(t)
                    .map_err(|e| Error::Invalid(format!("index= on {c:?} of table {name:?}: {e}")))?,
                // A recipe not computed yet, or a table with no columns yet: checked when typed.
                _ => {}
            }
        }
        let t = table.id;
        table.index_cols = serde_json::to_string(index).expect("names serialize");
        self.catalog.put(&[table]).await?;
        self.maintain([t].into()).await;
        Ok(())
    }

    /// The jobs among `taken` whose cells first give an `index=` column a type the index cannot
    /// handle, each with its error: the user sees it at the first run, never an unindexed column.
    pub(crate) async fn unindexable(
        &self,
        taken: &[(StreamId, Vec<Pending>)],
        jobs: &HashMap<StreamId, JobId>,
    ) -> Vec<(JobId, String)> {
        let cells = taken
            .iter()
            .flat_map(|(id, ps)| ps.iter().flat_map(move |p| p.part.cells.iter().map(move |c| (id, c))));
        let cells: Vec<_> = cells.collect();
        if cells.is_empty() {
            return vec![];
        }
        let Ok(tables) = self.catalog.tables().await else { return vec![] };
        let mut out = vec![];
        for (id, c) in cells {
            let Some(table) = tables.iter().find(|x| x.id == id.1) else { continue };
            let index: Vec<String> = serde_json::from_str(&table.index_cols).unwrap_or_default();
            let Some(t) =
                index.contains(&c.column).then(|| fg_store::schema::field_of(&c.column, Some(&c.value_type)))
            else {
                continue;
            };
            let t = t.map(|f| f.data_type().clone()).unwrap_or(DataType::Null);
            if t != DataType::Null && index::indexable(&t).is_err() {
                let why = format!(
                    "index= on {:?} of table {:?}: its values are {t}, which the index cannot order",
                    c.column, table.name
                );
                out.push((jobs[id], why));
            }
        }
        out
    }

    /// The columns of `t` with their types: stored ones, and recipes' (typed once computed).
    async fn types(&self, t: TableId) -> Result<BTreeMap<String, Option<DataType>>> {
        let mut out = BTreeMap::new();
        if let Some(head) = self.catalog.head(t).await? {
            let stored = self.facts.stored(&self.store, &self.catalog, t).await?;
            out.extend(stored.fields().iter().map(|f| (f.name().clone(), Some(f.data_type().clone()))));
            for f in self.catalog.files(t, head).await? {
                let Some(c) = f.column_name else { continue };
                let typed = fg_store::schema::field_of(&c, f.value_type.as_deref()).ok();
                out.insert(c, typed.map(|f| f.data_type().clone()).filter(|t| *t != DataType::Null));
            }
        }
        for r in self.catalog.recipes(t).await? {
            out.entry(r.column_name).or_insert(None);
        }
        Ok(out)
    }

    /// The fragments of `t` that open leases write cells for, or `None` when no compaction of
    /// `t` may start now: a lease holds the whole table, one is compacting it, or every system
    /// slot is taken.
    fn held(&self, t: TableId) -> Option<BTreeSet<FileId>> {
        let fleet = self.fleet.lock().unwrap();
        let leases: Vec<&Lease> = fleet.leases.values().map(|h| &h.lease).collect();
        let system = leases.iter().filter(|l| matches!(l.work, Work::System(_))).count();
        if system >= SLOTS * fleet.nodes.len().max(1) {
            return None;
        }
        let waiting = fleet.waiting.iter().flatten();
        let mut held = BTreeSet::new();
        for l in leases.into_iter().chain(waiting).filter(|l| l.table == t) {
            match (&l.work, &l.region.fragments) {
                (Work::Graph(_), Some(fragments)) => held.extend(fragments.iter().copied()),
                _ => return None,
            }
        }
        Some(held)
    }

    /// The files the system leases among `gens` replace, each with its table: the compacted
    /// fragments and every cell run on them, at the table's head.
    /// The jobs of the compactions among `gens` that must yield, their parts dropped: a user lease
    /// on their table covers one of their fragments (it was granted while they ran), or the files on
    /// their fragments changed since their lease. Rescheduled when that lease ends.
    pub(crate) async fn yields(&self, gens: &[(fg_model::ids::GenId, TableId)]) -> Vec<JobId> {
        let mut compacting = vec![];
        {
            let fleet = self.fleet.lock().unwrap();
            let users: Vec<&Lease> = fleet
                .leases
                .values()
                .map(|h| &h.lease)
                .chain(fleet.waiting.iter().flatten())
                .filter(|l| matches!(l.work, Work::Graph(_)))
                .collect();
            for (g, _) in gens {
                let Some(l) = fleet.leases.get(g).map(|h| &h.lease) else { continue };
                let Work::System(SystemOp::Compact { fragments }) = &l.work else { continue };
                let on = |u: &&&Lease| {
                    u.table == l.table
                        && u.region.fragments.as_ref().is_none_or(|f| f.iter().any(|f| fragments.contains(f)))
                };
                let read: BTreeSet<FileId> =
                    l.state.files.iter().filter(|f| fragments.contains(&f.fragment)).map(|f| f.id).collect();
                compacting.push((l.job, l.table, fragments.clone(), read, users.iter().any(|u| on(&u))));
            }
        }
        let mut out = vec![];
        for (job, t, fragments, read, covered) in compacting {
            // A catalog error yields too: committing unchecked could retire cells it never rewrote.
            let head = self.catalog.head(t).await.map(|h| h.unwrap_or(0));
            let files = match head {
                Ok(h) => self.catalog.files(t, h).await,
                Err(e) => Err(e),
            };
            let now = files.map(|fs| {
                fs.into_iter()
                    .filter(|f| fragments.contains(&f.fragment))
                    .map(|f| f.id)
                    .collect::<BTreeSet<_>>()
            });
            eprintln!(
                "PROBE yields job={} t={} frags={:?} covered={covered} same={:?}",
                job.0,
                t.0,
                fragments,
                now.as_ref().ok().map(|n| n == &read)
            );
            if covered || now.ok() != Some(read) {
                out.push(job);
            }
        }
        out
    }

    pub(crate) async fn retired(
        &self,
        gens: &[(fg_model::ids::GenId, TableId)],
    ) -> Result<Vec<(TableId, FileId)>> {
        let compacting: Vec<(TableId, Vec<FileId>)> = {
            let fleet = self.fleet.lock().unwrap();
            let lease = |g| fleet.leases.get(g).map(|h| &h.lease);
            let work = gens.iter().filter_map(|(g, _)| lease(g)).map(|l| (l.table, &l.work));
            let compact = work.filter_map(|(t, w)| match w {
                Work::System(SystemOp::Compact { fragments }) => Some((t, fragments.clone())),
                _ => None,
            });
            compact.collect()
        };
        let mut out = vec![];
        for (t, fragments) in compacting {
            let head = self.catalog.head(t).await?.unwrap_or(0);
            let files = self.catalog.files(t, head).await?;
            out.extend(files.iter().filter(|f| fragments.contains(&f.fragment)).map(|f| (t, f.id)));
        }
        Ok(out)
    }

    /// `drop cache:<op>` (a name or an op key): retires the live cell runs of each of its keys at a
    /// new version of their table, with their columns' coverage, so the next reader computes.
    pub(crate) async fn drop_cache(&self, op: &str) -> Result<fg_model::wire::Reply> {
        let q = Query {
            filter: Some("name = ? OR op_key = ?".into()),
            binds: vec![op.into(), op.into()],
            ..Query::default()
        };
        let keys: Vec<_> =
            self.catalog.rows::<fg_model::fleet::Op>(q).await?.into_iter().map(|o| o.op_key).collect();
        if keys.is_empty() {
            return Err(Error::NotFound(format!("op {op:?}")));
        }
        // Its cell runs only: 1→N children (in data fragments) keep their `cache:` run until MVP 3.
        let (mut runs, cells) = (BTreeMap::<TableId, Vec<File>>::new(), self.catalog.cell_runs(&keys).await?);
        for f in cells.into_iter().filter(|f| f.op_key.is_some_and(|k| keys.contains(&k))) {
            runs.entry(f.table_id).or_default().push(f);
        }
        for (t, files) in runs {
            if let Some((_, (job, _))) = self.claims.lock().unwrap().iter().find(|((c, _), _)| *c == t) {
                return Err(Error::Conflict(format!("running job {job} writes table {}", t.0)));
            }
            let _lock = self.locks.lock([t]).await;
            // Coverage first: a failure between the two costs a recompute, never covered cells that are gone.
            for column in files.iter().filter_map(|f| f.column_name.as_deref()).collect::<BTreeSet<_>>() {
                self.catalog.drop_coverage(t, column).await?;
            }
            let head =
                self.catalog.head(t).await?.ok_or_else(|| Error::NotFound(format!("table {}", t.0)))?;
            let (from, to, kind) = (Some(head), head + 1, VersionKind::Edit);
            let advances = vec![Advance {
                table: t,
                from,
                to,
                lance: None,
                kind,
                rows: 0,
                job: None,
                files: vec![],
                coverage: vec![],
            }];
            let retired = files.iter().map(|f| (t, f.id)).collect();
            self.catalog.commit(&RoundRecord { advances, retired, ..RoundRecord::default() }).await?;
            self.edited(t).await;
        }
        Ok(fg_model::wire::Reply::Done)
    }
}

/// Serves a control request; an edit (define, append, update, delete) may leave its table worth
/// compacting, as a round may.
pub(crate) async fn control(s: &Arc<Shared>, rpc: Rpc, rows: Vec<RecordBatch>) -> crate::control::Answer {
    let edited = match &rpc {
        Rpc::Define { table, .. } | Rpc::Update { table, .. } | Rpc::Delete { table, .. } => {
            Some(table.clone())
        }
        Rpc::Append { table } if !rows.is_empty() => Some(table.clone()),
        _ => None,
    };
    let answer = crate::control::control(s, rpc, rows).await;
    // Off the reply's path: an edit never waits on scheduling.
    if let Some(t) = edited.filter(|_| answer.is_ok()) {
        let s = s.clone();
        tokio::spawn(async move {
            if let Ok(Some(t)) = s.catalog.table_id(&t).await {
                s.maintain([t].into()).await;
            }
        });
    }
    answer
}

/// The live fragments of `files` holding some `index` column with no index run for it. A
/// computed column (one with cell runs) is indexed in its runs, so a fragment lacks it only when
/// it has runs of it and none carries the index; a stored column is indexed in the fragment.
/// `None` when every one has its runs.
fn unindexed(files: &[File], index: &[String], stored: &BTreeSet<String>) -> Option<Vec<FileId>> {
    let lacks = |frag: &File, c: &String| {
        let computed = files.iter().any(|f| f.column_name.as_ref() == Some(c));
        let on = |f: &&File| f.fragment == frag.id && f.column_name.as_ref() == Some(c);
        let cells: Vec<&File> = files.iter().filter(on).collect();
        match computed {
            true => !cells.is_empty() && !cells.iter().any(|f| index::has_run(f, c)),
            false => stored.contains(c) && !index::has_run(frag, c),
        }
    };
    let fragments = files.iter().filter(|f| f.id == f.fragment && index.iter().any(|c| lacks(f, c)));
    let out: Vec<FileId> = fragments.map(|f| f.id).collect();
    (!out.is_empty()).then_some(out)
}

#[cfg(test)]
#[path = "tests/system.rs"]
mod tests;
