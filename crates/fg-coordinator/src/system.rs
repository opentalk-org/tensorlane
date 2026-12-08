//! System-op scheduling (compaction & `drop cache:<op>`).

use crate::catalog_put::{CatalogEdit, PROJECT};
use crate::gc::{compact, index};
use crate::intake::{Pending, StreamId};
use crate::tables::FileRef;
use crate::{Run, Shared, blocks::IdGrant, facts, jobs::Target, jobs::now};
use arrow_array::RecordBatch;
use fg_logic::ir::Name;
use fg_model::fleet::LinkRow;
use fg_model::ids::{FileId, GenId, JobId, RowAddr, TableId};
use fg_model::lease::{Lease, SystemOp, Work};
use fg_model::record::{Coverage, File, Job, JobState, Query, Recipe, Version, VersionKind};
use fg_model::rpc::{Rpc, RunOptions};
use fg_model::{Error, Result};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

pub const AT: usize = 8;
pub const SLOTS: usize = 1;
type CompactPart = (TableId, Option<u64>, Vec<FileId>, Vec<FileRef>);

impl Shared {
    /// Leases a compaction of each of `tables` worth one; a failed check waits for the next round.
    pub(crate) async fn maintain(self: &Arc<Self>, tables: BTreeSet<TableId>) {
        for t in tables {
            let _ = self.compact(t).await;
        }
    }

    #[cfg(test)]
    pub(crate) async fn computes(
        &self,
        plan: &facts::Plan,
        (t, names): (TableId, &[Name]),
        head: u64,
        run: &RunOptions,
    ) -> Result<Vec<FileId>> {
        let (files, cov, recs) = futures::try_join!(
            self.catalog.files(t, head),
            self.catalog.coverage(t),
            self.catalog.recipes(t)
        )?;
        Ok(lacking_fragments(plan, (t, names), run, (&files, &cov, &recs)))
    }

    pub(crate) fn due(&self) -> BTreeSet<TableId> {
        std::mem::take(&mut self.due.lock().unwrap())
    }

    async fn reserve_compact(&self) -> Result<(JobId, GenId, IdGrant, std::ops::Range<u64>)> {
        let (job, g, mut ids) =
            (self.blocks.job().await?, self.blocks.generation().await?, IdGrant::default());
        let first = self.blocks.ids(&mut ids).await?;
        Ok((job, g, ids, first))
    }

    async fn compact(self: &Arc<Self>, t: TableId) -> Result<()> {
        fn unheld(fs: &[File], h: &BTreeSet<FileId>) -> Vec<File> {
            fs.iter().filter(|f| !h.contains(&f.fragment)).cloned().collect()
        }
        fn pick(free: &[File]) -> Option<Vec<FileId>> {
            compact::plan(free, 8_192).into_iter().find(|g| g.len() >= AT || g.len() == 1)
        }
        if self.fleet.lock().unwrap().nodes.is_empty() {
            return Ok(());
        }
        let Some(held) = self.held(t) else { return Ok(()) };
        let Some(head) = self.catalog.head(t).await? else { return Ok(()) };
        let files = self.catalog.files(t, head).await?;
        if files.iter().any(fg_store::ext_parquet::is_external) {
            return Ok(());
        }
        let group = pick(&unheld(&files, &held));
        let Ok(table) = self.catalog.table_row(t).await else { return Ok(()) };
        let index: Vec<String> = serde_json::from_str(&table.index_cols).unwrap_or_default();
        if group.is_none() && index.is_empty() {
            return Ok(());
        }
        let q = Query {
            filter: Some("name = ?".into()),
            binds: vec![format!("compact {}", table.name).into()],
            order: Some("submitted DESC".into()),
            limit: Some(1),
        };
        if self.catalog.rows::<Job>(q).await?.first().is_some_and(|j| j.status == JobState::Failed) {
            return Ok(());
        }
        let pre = if group.is_some() { Some(self.reserve_compact().await?) } else { None };
        let _t = self.locks.lock([t]).await;
        let Some(held_now) = self.held(t) else { return Ok(()) };
        let Some(head_row) = self.catalog.head_row(t).await? else { return Ok(()) };
        let (files, free, group) = if head_row.version == head && held_now == held {
            let free = unheld(&files, &held_now);
            (files, free, group)
        } else {
            let files = self.catalog.files(t, head_row.version).await?;
            let free = unheld(&files, &held_now);
            let group = pick(&free);
            (files, free, group)
        };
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
        let (job, g, ids, first) = match pre {
            Some(p) => p,
            None => self.reserve_compact().await?,
        };
        let record = Job {
            name: Some(format!("compact {}", table.name)),
            project_id: table.project_id,
            targets: serde_json::json!([table.name]).to_string(),
            ..facts::record(job, JobState::Running, now())
        };
        let mut lease = Lease::new(job, g, t, Work::System(SystemOp::Compact { fragments }), first);
        (lease.options.disk_cache, lease.options.index) = (table.disk_cache, index);
        (lease.heads, lease.lance) =
            (vec![(table.name, t, Some(head_row.version))], vec![(t, head_row.lance)]);
        (lease.state.files, lease.ttl_ms) = (files, self.config.lease_ttl.as_millis() as u64);
        self.jobs.begin(job);
        let run =
            Run::new(record.clone(), 1, Default::default(), Default::default(), Default::default(), None);
        self.runs.lock().unwrap().insert(job, run);
        self.intake.lock().unwrap().lease(g, job, ids);
        let this = (PROJECT, CatalogEdit::Job(record));
        crate::blocks::defer(self, vec![this]).await?;
        self.grant_group(vec![lease]).await;
        Ok(())
    }

    fn unleased_claim(&self, fleet: &crate::leases::Fleet, t: TableId) -> bool {
        let leased = |j: JobId| {
            fleet
                .leases
                .values()
                .map(|h| &h.lease)
                .chain(fleet.waiting.iter().flatten())
                .any(|u| u.job == j && u.table == t)
        };
        self.claims.lock().unwrap().iter().any(|((c, _), (j, _))| *c == t && !leased(*j))
    }

    /// Fragments of `t` open leases write cells for; `None` if whole table held, compacting, or slots full.
    fn held(&self, t: TableId) -> Option<BTreeSet<FileId>> {
        let fleet = self.fleet.lock().unwrap();
        let active = fleet.leases.values().map(|h| &h.lease);
        if active.clone().filter(|l| matches!(l.work, Work::System(_))).count()
            >= SLOTS * fleet.nodes.len().max(1)
        {
            return None;
        }
        let mut held = BTreeSet::new();
        for l in active.chain(fleet.waiting.iter().flatten()).filter(|l| l.table == t) {
            match (&l.work, &l.region.fragments) {
                (Work::Graph(_), Some(fs)) => held.extend(fs.iter().copied()),
                _ => return None,
            }
        }
        (!self.unleased_claim(&fleet, t)).then_some(held)
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) async fn yields(&self, gens: &[(GenId, TableId)]) -> Vec<JobId> {
        self.yields_with(gens).await.0
    }

    /// Compactions among `gens` that must yield, plus surviving tables' live files.
    pub(crate) async fn yields_with(
        &self,
        gens: &[(GenId, TableId)],
    ) -> (Vec<JobId>, BTreeMap<TableId, Vec<File>>) {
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
                let since = l.heads.first().and_then(|h| h.2).unwrap_or(0);
                let covered = self.unleased_claim(&fleet, l.table) || users.iter().any(|u| on(&u));
                compacting.push((l.job, l.table, fragments.clone(), read, covered, since));
            }
        }
        let (mut out, mut live_files) = (vec![], BTreeMap::new());
        for (job, t, fragments, read, covered, since) in compacting {
            if covered {
                out.push(job);
                continue;
            }
            let files = async { self.catalog.files(t, self.catalog.head(t).await?.unwrap_or(0)).await };
            let q = Query {
                filter: Some("table_id = ? AND version > ?".into()),
                binds: vec![t.0.into(), since.into()],
                ..Query::default()
            };
            let (files, versions) = tokio::join!(files, self.catalog.rows::<Version>(q));
            let edited = versions.map(|vs| {
                vs.iter().any(|v| match v.kind {
                    VersionKind::Edit => v.rows == 0,
                    k => k == VersionKind::Restore,
                })
            });
            match files {
                Ok(fs) => {
                    let now: BTreeSet<FileId> =
                        fs.iter().filter(|f| fragments.contains(&f.fragment)).map(|f| f.id).collect();
                    if now != read || edited.unwrap_or(true) {
                        out.push(job);
                    } else {
                        live_files.insert(t, fs);
                    }
                }
                Err(_) => out.push(job),
            }
        }
        (out, live_files)
    }

    /// Whether a fragment live at a head `plan` read retired since claim; releases claims if stale.
    pub(crate) async fn stale(&self, job: JobId, plan: &facts::Plan, targets: &[Target]) -> bool {
        fn live(fs: Vec<File>) -> BTreeSet<FileId> {
            fs.into_iter().filter(|f| f.id == f.fragment).map(|f| f.id).collect()
        }
        let read: Vec<_> = targets
            .iter()
            .flat_map(|t| std::iter::once(t).chain(&t.also))
            .filter_map(|x| plan.heads.get(&x.table).copied())
            .collect();
        let _held = self.locks.lock(read.iter().map(|(t, _)| *t)).await;
        for (t, v) in read {
            let Some(v) = v else { continue };
            let head = self.catalog.head(t).await.ok().flatten().unwrap_or(v);
            if head == v {
                continue;
            }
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

    fn compact_parts(&self, items: &[(StreamId, Vec<Pending>)], strict: bool) -> Result<Vec<CompactPart>> {
        let (fleet, mut out) = (self.fleet.lock().unwrap(), vec![]);
        for (id, parts) in items {
            let Some(l) = fleet.leases.get(&id.0).map(|h| &h.lease) else { continue };
            let Work::System(SystemOp::Compact { fragments }) = &l.work else { continue };
            let read = l.lance.iter().find(|(t, _)| *t == l.table).map(|x| x.1);
            let files = parts.iter().flat_map(|p| &p.part.files);
            match files.map(|f| crate::round::fragment(self, l.table, f)).collect::<Result<Vec<_>>>() {
                Ok(written) => out.push((l.table, read, fragments.clone(), written)),
                Err(e) if strict => return Err(e),
                Err(_) => {}
            }
        }
        Ok(out)
    }

    /// Precomputes immutable `compact::moved` maps for compactions in `taken`, off table locks.
    pub(crate) async fn compaction_moves(
        &self,
        taken: &[(StreamId, Vec<Pending>)],
    ) -> BTreeMap<TableId, compact::Moves> {
        let mut out = BTreeMap::new();
        for (t, read, replaced, written) in self.compact_parts(taken, false).unwrap_or_default() {
            if let Some(read) = read
                && let Ok(m) = compact::moved(&self.store, t, read, &replaced, &written).await
            {
                out.insert(t, m);
            }
        }
        out
    }

    /// Retired files, rebased deletes, and moved chain links for compactions among `kept`.
    pub(crate) async fn compactions(
        &self,
        kept: &[(StreamId, Vec<Pending>)],
        deletes: &BTreeMap<TableId, Vec<RowAddr>>,
        pre: &mut BTreeMap<TableId, compact::Moves>,
        known_files: &mut BTreeMap<TableId, Vec<File>>,
    ) -> Result<(Vec<(TableId, FileId)>, BTreeMap<TableId, Vec<RowAddr>>, Vec<LinkRow>)> {
        let (mut retired, mut deletes, mut links) = (vec![], deletes.clone(), vec![]);
        for (t, read, replaced, written) in self.compact_parts(kept, true)? {
            let files = match known_files.remove(&t) {
                Some(fs) => fs,
                None => self.catalog.files(t, self.catalog.head(t).await?.unwrap_or(0)).await?,
            };
            retired.extend(files.iter().filter(|f| replaced.contains(&f.fragment)).map(|f| (t, f.id)));
            let Some(read) = read else { continue };
            let moves = match pre.remove(&t) {
                Some(m) => m,
                None => compact::moved(&self.store, t, read, &replaced, &written).await?,
            };
            let q = Query {
                filter: Some(format!("call_key IN (SELECT call_key FROM chains WHERE table_id = {})", t.0)),
                ..Query::default()
            };
            let (rebased, link_rows) = futures::try_join!(
                compact::rebased(&self.store, &self.catalog, t, &moves),
                self.catalog.rows::<LinkRow>(q),
            )?;
            deletes.entry(t).or_default().extend(rebased);
            let json = |e: serde_json::Error| Error::Corrupt(format!("links row: {e}"));
            for mut l in link_rows {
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
}

/// Live fragments of `t` that a per-row lease of `names` computes from pre-fetched catalog state.
pub(crate) fn lacking_fragments(
    plan: &facts::Plan,
    (t, names): (TableId, &[Name]),
    run: &RunOptions,
    (files, coverage, recipes): (&[File], &[Coverage], &[Recipe]),
) -> Vec<FileId> {
    let t_files: Vec<File> = files.iter().filter(|f| f.table_id == t).cloned().collect();
    let live = t_files.iter().filter(|f| f.column_name.is_none() && f.retired.is_none()).map(|f| f.id);
    let Some(columns) =
        crate::options::read_at(plan, names).filter(|_| !crate::options::refreshes(&plan.graph, names, run))
    else {
        return live.collect();
    };
    let t_recipes: Vec<_> = recipes.iter().filter(|r| r.table_id == t).cloned().collect();
    let lacking = facts::lacking(&t_files, coverage, &columns, &t_recipes);
    let held: Vec<FileId> = live.clone().filter(|f| lacking.contains(f)).collect();
    if held.is_empty() { live.collect() } else { held }
}

/// Serves a control request; an edit may trigger an async compaction check.
pub(crate) async fn control(s: &Arc<Shared>, rpc: Rpc, rows: Vec<RecordBatch>) -> crate::control::Answer {
    let edited = match &rpc {
        Rpc::Update { table, .. }
        | Rpc::Upsert { table }
        | Rpc::Delete { table, .. }
        | Rpc::DeleteWhere { table, .. } => Some((table.clone(), false)),
        Rpc::Append { table } if !rows.is_empty() => Some((table.clone(), true)),
        _ => None,
    };
    let answer = crate::control::control(s, rpc, rows).await;
    if let Some((t, is_append)) = edited.filter(|_| answer.is_ok()) {
        let check = !is_append || {
            let mut m = s.appends.lock().unwrap();
            let n = m.entry(t.clone()).or_default();
            *n += 1;
            *n == 1 || (*n).is_multiple_of(AT as u64) || (*n + 1).is_multiple_of(AT as u64)
        };
        if check {
            let s = s.clone();
            tokio::spawn(async move {
                if let Ok(Some(t)) = s.catalog.table_id(&t).await {
                    s.maintain([t].into()).await;
                }
            });
        }
    }
    answer
}

#[cfg(test)]
#[path = "tests/system.rs"]
mod tests;
