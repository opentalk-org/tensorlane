//! System-op scheduling (core-model §1 and §2 "Compaction"). After each round, every table it
//! advanced is checked: `compact::plan` over its live files at its head, leaving out the fragments
//! an open lease writes cells for (a lease over a whole table holds all of them). A group of at
//! least `AT` fragments, or one fragment whose runs need folding, runs as its own job
//! `compact <table>`: one `Work::System(Compact)` lease. It names no workers, so it takes no user
//! capacity, and at most `SLOTS` system leases run per node, so it never waits for user work
//! either. The round that commits its part retires the group's fragments and their cell runs.
//! A table whose last compaction failed gets no other on its own, so none retries every round.
//! `drop cache:<op>` retires that op's cell runs too, at a new version of each table holding them.

use crate::{Run, Shared, blocks::IdGrant, facts, jobs::now};
use arrow_array::RecordBatch;
use fg_model::fleet::LinkRow;
use fg_model::ids::JobId;
use fg_model::ids::{FileId, TableId};
use fg_model::lease::{Lease, SystemOp, Work};
use fg_model::record::{File, Job, JobState, Query, VersionKind};
use fg_model::rpc::Rpc;
use fg_model::{Error, Result};
use fg_store::catalog::{Advance, RoundRecord};
use fg_store::{compact, index};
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

    /// The tables due a check since the last round (their leases ended).
    pub(crate) fn due(&self) -> BTreeSet<TableId> {
        std::mem::take(&mut self.due.lock().unwrap())
    }

    async fn compact(self: &Arc<Self>, t: TableId) -> Result<()> {
        // Under t's lock: two checks never both lease, and no round commits between read and lease.
        let _t = self.locks.lock([t]).await;
        let Some(held) = self.held(t) else {
            return Ok(());
        };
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
        let Some(fragments) = group.or_else(|| crate::indexes::unindexed(&free, &index, &stored)) else {
            return Ok(());
        };
        let job = self.blocks.job().await?;
        let record = Job {
            name: Some(format!("compact {}", table.name)),
            project_id: table.project_id,
            targets: serde_json::json!([table.name]).to_string(),
            ..crate::jobs::record(job, JobState::Running, now())
        };
        let this = (fg_store::reconcile::PROJECT, fg_store::reconcile::CatalogEdit::Job(record.clone()));
        crate::blocks::defer(self, vec![this]).await?;
        let (generation, mut ids) = (self.blocks.generation().await?, IdGrant::default());
        let first = self.blocks.ids(&mut ids).await?;
        let mut lease = Lease::new(job, generation, t, Work::System(SystemOp::Compact { fragments }), first);
        lease.options.disk_cache = table.disk_cache;
        lease.heads = vec![(table.name, t, Some(head))];
        lease.lance = facts::lance(&self.catalog, &lease.heads).await?;
        lease.options.index = index;
        (lease.state.files, lease.ttl_ms) = (files, self.config.lease_ttl.as_millis() as u64);
        self.jobs.begin(job);
        let (counts, ops, meters, since) =
            (Default::default(), Default::default(), Default::default(), Instant::now());
        let (again, edges) = (None, Default::default());
        let run = Run { record, counts, open: 1, ops, since, meters, restarts: 0, again, edges };
        self.runs.lock().unwrap().insert(job, run);
        self.intake.lock().unwrap().lease(generation, job, ids);
        self.grant_group(vec![lease]).await;
        Ok(())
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
                // A job claiming a column of t with no lease yet is planning: it may lease any fragment.
                let leased = |j: JobId| users.iter().any(|u| u.job == j);
                let claims = self.claims.lock().unwrap();
                let planning = claims.iter().any(|((c, _), (j, _))| *c == l.table && !leased(*j));
                let since = l.heads.first().and_then(|h| h.2).unwrap_or(0);
                let covered = planning || users.iter().any(|u| on(&u));
                compacting.push((l.job, l.table, fragments.clone(), read, covered, since));
            }
        }
        let mut out = vec![];
        for (job, t, fragments, read, covered, since) in compacting {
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
            // An edit since it read may have voided rows of its fragments, which it would bring back.
            let q = Query {
                filter: Some("table_id = ? AND version > ?".into()),
                binds: vec![t.0.into(), since.into()],
                ..Query::default()
            };
            let edits = self
                .catalog
                .rows::<fg_model::record::Version>(q)
                .await
                .map(|vs| vs.iter().any(|v| matches!(v.kind, VersionKind::Edit | VersionKind::Restore)));
            if covered || now.ok() != Some(read) || edits.unwrap_or(true) {
                out.push(job);
            }
        }
        out
    }

    /// Whether a fragment live at a head `plan` read for one of its `targets` has retired since,
    /// once the job claims them (`yields` sees the claim from then on): then the plan is stale,
    /// and its claims are released so it plans again.
    pub(crate) async fn stale(
        &self,
        job: JobId,
        plan: &facts::Plan,
        targets: &[crate::jobs::Target],
    ) -> bool {
        let live = |fs: Vec<File>| {
            fs.into_iter().filter(|f| f.id == f.fragment).map(|f| f.id).collect::<BTreeSet<_>>()
        };
        let mut read = vec![];
        for target in targets {
            read.extend(
                std::iter::once(target).chain(&target.also).filter_map(|x| plan.heads.get(&x.table).copied()),
            );
        }
        // Under their locks: a round that checked `yields` before the claim has committed by now.
        let _held = self.locks.lock(read.iter().map(|(t, _)| *t)).await;
        for (t, v) in read {
            let Some(v) = v else { continue };
            let head = self.catalog.head(t).await.ok().flatten().unwrap_or(v);
            let (then, now) =
                (self.catalog.files(t, v).await.map(live), self.catalog.files(t, head).await.map(live));
            if then.is_err() || now.is_err() || !then.unwrap_or_default().is_subset(&now.unwrap_or_default())
            {
                self.claims.lock().unwrap().retain(|_, (j, _)| *j != job);
                return true;
            }
        }
        false
    }

    /// Per compaction among `kept`: the files it retires (those on its fragments at the head), and
    /// `deletes` plus the rows of its rewrite that voids committed since it read (a job's
    /// retraction or refresh) void, so they stay void (`compact::rebased`), and the stored links
    /// whose rows it moved, with their new rows. Only its own fragments map: a user part of the
    /// same round writes others.
    pub(crate) async fn compactions(
        &self,
        kept: &[(crate::intake::StreamId, Vec<crate::intake::Pending>)],
        deletes: &BTreeMap<TableId, Vec<fg_model::ids::RowAddr>>,
    ) -> Result<(Vec<(TableId, FileId)>, BTreeMap<TableId, Vec<fg_model::ids::RowAddr>>, Vec<LinkRow>)> {
        let (mut retired, mut deletes, mut compacting, mut links) = (vec![], deletes.clone(), vec![], vec![]);
        {
            let fleet = self.fleet.lock().unwrap();
            for (id, parts) in kept {
                let Some(l) = fleet.leases.get(&id.0).map(|h| &h.lease) else { continue };
                let Work::System(SystemOp::Compact { fragments }) = &l.work else { continue };
                let read = l.lance.iter().find(|(t, _)| *t == l.table).map(|x| x.1);
                let files = parts.iter().flat_map(|p| &p.part.files);
                let written =
                    files.map(|f| crate::round::fragment(self, l.table, f)).collect::<Result<Vec<_>>>()?;
                compacting.push((l.table, read, fragments.clone(), written));
            }
        }
        for (t, read, replaced, written) in compacting {
            let files = self.catalog.files(t, self.catalog.head(t).await?.unwrap_or(0)).await?;
            retired.extend(files.iter().filter(|f| replaced.contains(&f.fragment)).map(|f| (t, f.id)));
            let Some(read) = read else { continue };
            let moves = compact::moved(&self.store, t, read, &replaced, &written).await?;
            deletes
                .entry(t)
                .or_default()
                .extend(compact::rebased(&self.store, &self.catalog, t, &moves).await?);
            let of_t = format!("call_key IN (SELECT call_key FROM chains WHERE table_id = {})", t.0);
            let q = Query { filter: Some(of_t), ..Query::default() };
            for mut l in self.catalog.rows::<LinkRow>(q).await? {
                let json = |e: serde_json::Error| Error::Corrupt(format!("links row: {e}"));
                let rows: Vec<fg_model::formats::Loc> = serde_json::from_str(&l.rows).map_err(json)?;
                let moved = moves.locs(&rows);
                if moved != rows {
                    l.rows = serde_json::to_string(&moved).map_err(json)?;
                    links.push(l);
                }
            }
        }
        Ok((retired, deletes, links))
    }

    /// `Project.view(store=False)`: records unstored view `name` once its SQL plans (definitions.md).
    pub(crate) async fn define_view(
        &self,
        name: &str,
        sql: &str,
        params: &str,
    ) -> Result<fg_model::wire::Reply> {
        let edit = fg_store::sql::define_view(&self.store, &self.catalog, name, sql, params).await?;
        crate::blocks::edit(self, vec![edit]).await?;
        Ok(fg_model::wire::Reply::Done)
    }

    /// Records stored view `name`'s SQL as its table's definition until its first commit, so a
    /// query sees the columns it will have.
    pub(crate) async fn stored_view(&self, t: TableId, name: &str, sql: &str, params: &str) -> Result<()> {
        let (sql, params) = (sql.to_owned(), params.to_owned());
        let definition = serde_json::to_string(&fg_store::classify::StoredView { sql, params });
        let definition = definition.map_err(|e| fg_model::Error::Invalid(e.to_string()))?;
        let current = self.catalog.tables().await?.into_iter().find(|x| x.id == t).and_then(|x| x.definition);
        if self.catalog.head(t).await?.is_some() || current.as_ref() == Some(&definition) {
            return Ok(());
        }
        let edit = self.catalog.viewed(name, definition).await?;
        crate::blocks::edit(self, vec![edit]).await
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

/// Serves a control request; an edit (append, update, delete; a define itself) may leave its
/// table worth compacting, as a round may.
pub(crate) async fn control(s: &Arc<Shared>, rpc: Rpc, rows: Vec<RecordBatch>) -> crate::control::Answer {
    let edited = match &rpc {
        Rpc::Update { table, .. } | Rpc::Delete { table, .. } => Some(table.clone()),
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

#[cfg(test)]
#[path = "tests/system.rs"]
mod tests;
