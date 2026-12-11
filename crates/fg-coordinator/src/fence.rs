//! Generation fencing, relet scheduling, job termination, and round edit collection.

use crate::catalog_put::{CatalogEdit, PROJECT};
use crate::jobs::{Count, Event};
use crate::{Shared, facts, leases::Stealing, round::Trigger};
use fg_logic::fence::{Dep, Producer, cascade};
use fg_logic::ir::LeaseIr;
use fg_model::Result;
use fg_model::ids::{FileId, GenId, JobId, TableId};
use fg_model::record::{Job, JobState};
use fg_model::wire::{Fence, Lease, Msg, Notice, Work};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, atomic::Ordering::Relaxed};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Why {
    Cancel,
    Lost,
}

pub(crate) fn message(g: GenId, why: Why, received: Vec<(TableId, u64)>) -> Fence {
    Fence { generation: g, frontier: (why == Why::Lost).then_some(received) }
}

fn producer(lease: &Lease) -> Producer {
    let Work::Graph(ir) = &lease.work else { return Producer::Block };
    let per_row = LeaseIr::decode(ir).is_ok_and(|ir| facts::columns_of(&ir.graph, &ir.run).is_some());
    if per_row { Producer::Readdressable } else { Producer::Block }
}

pub(crate) fn relet_due(fenced_at: u64, ended: u64, in_round: usize) -> bool {
    ended > fenced_at && in_round == 0
}

impl Shared {
    pub(crate) async fn fence(&self, g: GenId, why: Why) {
        let (reached, lost) = self.cascade(g, why);
        self.intake.lock().unwrap().unread(&lost);
        for (h, why) in reached {
            self.fence_one(h, why).await;
        }
    }

    fn cascade(&self, g: GenId, why: Why) -> (Vec<(GenId, Why)>, BTreeSet<FileId>) {
        let deps = self.intake.lock().unwrap().deps();
        let (deps, groups) = {
            let fleet = self.fleet.lock().unwrap();
            let kind = |p: GenId| fleet.leases.get(&p).map_or(Producer::Block, |h| producer(&h.lease));
            let deps: Vec<_> = deps
                .into_iter()
                .map(|(consumer, producer, file)| Dep { consumer, producer, file, kind: kind(producer) })
                .collect();
            (deps, fleet.groups.clone())
        };
        let intake = self.intake.lock().unwrap();
        let within = |p: GenId, f| match (p == g, why) {
            (true, Why::Cancel) => intake.is_committed(f),
            _ => intake.within(p, f),
        };
        let job = intake.job(g);
        let kin = |h: GenId| groups.iter().any(|m| m.contains(&g) && m.contains(&h));
        let reached = cascade(&[g], &deps, &groups, within);
        let lost = deps
            .iter()
            .filter(|d| {
                reached.contains(&d.producer) && d.kind == Producer::Block && !within(d.producer, d.file)
            })
            .map(|d| d.file)
            .collect();
        let same = |h: GenId| h == g || kin(h) || (why == Why::Cancel && intake.job(h) == job);
        (reached.into_iter().map(|h| (h, if same(h) { why } else { Why::Lost })).collect(), lost)
    }

    async fn fence_one(&self, g: GenId, why: Why) {
        let Some(received) = self.intake.lock().unwrap().fence(g) else { return };
        let fence = message(g, why, received);
        if let Some(Stealing::Asking(ask)) = self.fleet.lock().unwrap().stealing.insert(g, Stealing::Fenced) {
            ask.abort();
        }
        let writes =
            self.fleet.lock().unwrap().leases.get(&g).map(|h| facts::writes(&h.lease)).unwrap_or_default();
        let readers = self.fleet.lock().unwrap().readers(&writes, g, &Msg::Fence(fence.clone()));
        let streams = if why == Why::Lost { self.streams_of(g) } else { vec![] };
        if why == Why::Lost {
            self.fleet.lock().unwrap().relets.push((g, self.started.load(Relaxed)));
        }
        if let Some(stream) = self.lease_stream(g) {
            let _ = tokio::time::timeout(self.config.beat, stream.send(Msg::Fence(fence.clone()))).await;
        }
        for (reader, msg) in readers {
            let _ = tokio::time::timeout(self.config.beat, reader.send(msg)).await;
        }
        for s in streams {
            s.fail("its generation is fenced").await;
        }
        self.notify(Notice { fences: vec![fence], ..Notice::default() });
    }

    pub(crate) async fn node_lost(self: &Arc<Self>, node: u64) {
        let (gens, hello): (Vec<GenId>, _) = {
            let mut fleet = self.fleet.lock().unwrap();
            fleet.nodes.remove(&node).map(|n| (n.leases.into_iter().collect(), n.hello)).unwrap_or_default()
        };
        if let Some(h) = hello {
            let _ = self.catalog.put(&[crate::metrics::node_row(&h, false)]).await;
        }
        for g in gens {
            self.fence(g, Why::Lost).await;
        }
        self.kick(Trigger::Now);
    }

    pub(crate) async fn relet_ready(self: &Arc<Self>, ended: u64) {
        let ended = self.ended.fetch_max(ended, Relaxed).max(ended);
        let relets = std::mem::take(&mut self.fleet.lock().unwrap().relets);
        let flying = |g| self.intake.lock().unwrap().in_round(g);
        let (due, wait): (Vec<_>, _) =
            relets.into_iter().partition(|(g, at)| relet_due(*at, ended, flying(*g)));
        let due: Vec<(GenId, Option<Lease>)> = {
            let mut fleet = self.fleet.lock().unwrap();
            fleet.relets.extend(wait);
            due.into_iter().map(|(g, _)| (g, fleet.leases.get(&g).map(|h| h.lease.clone()))).collect()
        };
        let groups = self.fleet.lock().unwrap().groups.clone();
        let mut fresh = vec![];
        for (g, lease) in due {
            let job = {
                let mut intake = self.intake.lock().unwrap();
                let job = intake.job(g);
                intake.drop_pending(g);
                intake.end(g, BTreeMap::new());
                job
            };
            let open = |j: &JobId| self.runs.lock().unwrap().get_mut(j).map(|r| r.open += 1).is_some();
            let (Some(job), Some(mut lease)) = (job.filter(open), lease) else { continue };
            let relet: Vec<&Lease> = fresh.iter().map(|f: &(GenId, Lease)| &f.1).collect();
            lease.inputs.retain(|i| self.fleet.lock().unwrap().written(job, i.table, &relet));
            match self.relet(lease).await {
                Ok(new) => fresh.push((g, new)),
                Err(e) => self.fail(job, format!("relet of gen {}: {e}", g.0)).await,
            }
        }
        while let Some((g, lease)) = fresh.pop() {
            let kin = groups.iter().find(|m| m.contains(&g)).cloned().unwrap_or_default();
            let (mut group, rest) = fresh.into_iter().partition::<Vec<_>, _>(|(h, _)| kin.contains(h));
            fresh = rest;
            group.push((g, lease));
            group.sort_by_key(|(_, l)| l.region.rank);
            self.grant_group(group.into_iter().map(|(_, l)| l).collect()).await;
        }
        if ended > 0 {
            self.end_drained().await;
        }
    }

    pub(crate) async fn relet(&self, mut lease: Lease) -> Result<Lease> {
        let ids = self.regen(&mut lease).await?;
        for (_, t, v) in &mut lease.heads {
            *v = self.catalog.head(*t).await?;
        }
        lease.lance = facts::lance(&self.catalog, &lease.heads).await?;
        if let Work::Graph(ir) = &lease.work {
            let ir = LeaseIr::decode(ir)?;
            let columns = facts::columns_of(&ir.graph, &ir.run).unwrap_or_default();
            let op_keys = facts::op_keys(&ir.graph, &ir.run);
            lease.state =
                facts::lease_state(&self.catalog, lease.table, &lease.heads, &columns, &op_keys).await?;
            lease.state.stale = crate::resume::stale(self, &lease, &op_keys).await?;
            lease.state.chains = crate::resume::starts(self, &lease, &op_keys).await?;
        }
        self.intake.lock().unwrap().lease(lease.generation, lease.job, ids);
        Ok(lease)
    }

    pub(crate) async fn refuse_writer(&self, tag: JobId, why: &str) {
        let gens: Vec<GenId> =
            self.writers.lock().unwrap().iter().filter(|(_, j)| **j == tag).map(|(g, _)| *g).collect();
        for g in gens {
            let received = self.intake.lock().unwrap().received(g);
            for (t, seq) in received {
                let invalid = (fg_model::wire::ErrorKind::Invalid, why);
                crate::round::refuse(self, (g, t), vec![seq], invalid, &vec![]).await;
            }
        }
    }

    pub(crate) async fn fail(&self, job: JobId, why: String) {
        self.fail_by(job, why, None).await
    }

    fn lease_op(&self, g: GenId) -> Option<String> {
        let fleet = self.fleet.lock().unwrap();
        let Work::Graph(ir) = fleet.leases.get(&g).map(|h| &h.lease.work)? else { return None };
        let ir = LeaseIr::decode(ir).ok()?;
        let op = |n: &fg_logic::ir::Name| Some(crate::op_spec(ir.graph.nodes.get(n)?)?.name.clone());
        let mut ops: BTreeSet<String> = ir.run.iter().filter_map(op).collect();
        ops.pop_first().filter(|_| ops.is_empty())
    }

    pub(crate) async fn fail_gen(&self, job: JobId, g: GenId, message: &str) {
        self.fail_by(job, format!("gen {}: {message}", g.0), self.lease_op(g)).await
    }

    pub(crate) async fn fail_by(&self, job: JobId, why: String, op: Option<String>) {
        self.refuse_writer(job, &why).await;
        self.stop(job, Event::Fail(why, op)).await;
    }

    pub(crate) async fn stop(&self, job: JobId, event: Event) {
        let gens = self.intake.lock().unwrap().gens_of(job);
        for g in gens {
            self.fence(g, Why::Cancel).await;
            self.intake.lock().unwrap().end(g, BTreeMap::new());
        }
        self.finish(job, event).await;
    }

    pub(crate) async fn finish(&self, job: JobId, event: Event) {
        let Some(run) = self.runs.lock().unwrap().remove(&job) else { return };
        self.claims.lock().unwrap().retain(|_, (j, _)| *j != job);
        let mut record = self.terminal(&run, &run.counts, &event);
        let (state, reason) = (record.status, record.error.clone());
        let tagged = if state == JobState::Succeeded { self.auto_tag(&mut record).await } else { Ok(()) };
        let reffed = self.set_job_ref(job, state, &record.options).await;
        if let (Some(why), Event::Fail(_, op)) = (&reason, &event) {
            let _ = self.record_failure(job, why, op.as_deref()).await;
        }
        let code = self.store_owed(run.record.bundle.as_deref()).await;
        let stored = if run.record.status == state && reason.is_none() && !record.pinned {
            Ok(())
        } else {
            let edges = run.edges.edits(job, &run.counts, std::iter::empty());
            let edit = (PROJECT, CatalogEdit::Job(record));
            crate::blocks::edit(self, std::iter::once(edit).chain(edges).collect()).await
        };
        self.settle_job(job, state, reason, code.and(tagged).and(reffed).and(stored));
    }

    pub(crate) async fn pin_job(&self, job: JobId, tag: Option<&str>) -> Result<()> {
        if let Some(t) = tag
            && t.is_empty()
        {
            return Err(fg_model::Error::Invalid("tag cannot be empty".into()));
        }
        let mut record =
            self.catalog.job(job).await?.ok_or_else(|| fg_model::Error::NotFound(format!("{job}")))?;
        record.pinned = true;
        self.runs.lock().unwrap().get_mut(&job).into_iter().for_each(|r| r.record.pinned = true);
        if let Some(t) = tag {
            self.catalog.set_tag(t, job).await?;
            let now_ms = crate::jobs::now().0 / 1000;
            self.catalog
                .ve()
                .set_ref(&self.store, &format!("refs/tags/{t}"), &job.to_string(), "tag", now_ms)
                .await?;
        }
        crate::blocks::edit(self, vec![(PROJECT, CatalogEdit::Job(record))]).await
    }

    pub(crate) async fn set_job_ref(&self, job: JobId, state: JobState, options: &str) -> Result<()> {
        let now_ms = crate::jobs::now().0 / 1000;
        let (ref_name, ref_kind) = match state {
            JobState::Succeeded => {
                let raw = serde_json::from_str::<fg_model::rpc::RunOptions>(options)
                    .ok()
                    .and_then(|o| o.branch)
                    .unwrap_or_else(|| "main".into());
                let branch = raw.trim().trim_start_matches("refs/heads/");
                if branch.is_empty()
                    || branch.contains("..")
                    || branch.starts_with('/')
                    || branch.ends_with('/')
                    || branch.chars().any(|c| c.is_control() || c.is_whitespace())
                {
                    return Err(fg_model::Error::Invalid(format!("invalid branch name `{raw}`")));
                }
                (format!("refs/heads/{branch}"), "branch")
            }
            _ => (format!("refs/failed/{job}"), "failed"),
        };
        self.catalog.ve().set_ref(&self.store, &ref_name, &job.to_string(), ref_kind, now_ms).await?;
        Ok(())
    }

    pub(crate) async fn auto_tag(&self, record: &mut Job) -> Result<()> {
        let tag = serde_json::from_str::<fg_model::rpc::RunOptions>(&record.options).ok().and_then(|o| o.tag);
        if let Some(tag) = tag.filter(|t| !t.is_empty()) {
            record.pinned = true;
            self.catalog.set_tag(&tag, record.id).await?;
            let now_ms = crate::jobs::now().0 / 1000;
            self.catalog
                .ve()
                .set_ref(&self.store, &format!("refs/tags/{tag}"), &record.id.to_string(), "tag", now_ms)
                .await?;
        }
        Ok(())
    }

    pub(crate) fn settle_job(&self, job: JobId, state: JobState, why: Option<String>, stored: Result<()>) {
        let state = self.jobs.settle(job, state, why, stored);
        self.notify(Notice { jobs: vec![(job, state)], ..Notice::default() });
    }

    pub(crate) async fn record_failed(&self, record: Job, why: String) -> Result<()> {
        tried(|| self.record_failure(record.id, &why, None)).await?;
        let record =
            Job { status: JobState::Failed, finished: Some(crate::jobs::now()), error: Some(why), ..record };
        tried(|| crate::blocks::defer(self, vec![(PROJECT, CatalogEdit::Job(record.clone()))])).await
    }

    pub(crate) async fn record_failure(&self, job: JobId, why: &str, op: Option<&str>) -> Result<()> {
        use crate::tables::{self, Change, ERRORS};
        use arrow_array::{ArrayRef, RecordBatch, StringArray};
        let t = tables::system_table(&self.catalog, ERRORS).await?;
        let text = |v: &str| Arc::new(StringArray::from(vec![v.to_owned()])) as ArrayRef;
        let records = RecordBatch::try_from_iter([
            ("_id", text(&job.to_string())),
            ("error_type", text("JobFailed")),
            ("message", text(&fg_model::user_text(why))),
            ("op", Arc::new(StringArray::from(vec![op])) as ArrayRef),
        ])?;
        let block = self.blocks.block(t).await?;
        let rows = tables::dataset_rows(ERRORS, &records, job, (block, 0))?;
        let id = FileId(self.blocks.files(1).await?.start);
        let file = tables::write_fragment(&self.store, t, id, &rows).await?;
        let _lock = self.locks.lock([t]).await;
        let change = Change { table: t, files: vec![file], deletes: vec![], job: Some(job) };
        crate::pipeline::commit_tables(self, &[change], Default::default(), &[t].into()).await.map(drop)
    }

    pub(crate) fn round_edits(
        &self,
        kept: &[(crate::intake::StreamId, Vec<crate::intake::Pending>)],
        jobs: &std::collections::HashMap<crate::intake::StreamId, JobId>,
        ends: bool,
    ) -> (Vec<Job>, Vec<(TableId, CatalogEdit)>) {
        let last: BTreeMap<_, _> =
            kept.iter().filter_map(|(id, ps)| Some((*id, ps.last()?.part.seq))).collect();
        let (intake, mut runs) = (self.intake.lock().unwrap(), self.runs.lock().unwrap());
        let (mut ending, mut edges) = (vec![], vec![]);
        for job in jobs.values().collect::<BTreeSet<_>>() {
            let Some(run) = runs.get_mut(job) else { continue };
            let mut counts = run.counts.clone();
            let mine = kept.iter().filter(|(id, _)| jobs[id] == *job).flat_map(|(_, ps)| ps);
            mine.clone().flat_map(|p| &p.part.cells).for_each(|c| _ = tally(&mut counts, c));
            if ends && intake.ends(*job, &last) == Some(run.open) {
                ending.push(self.terminal(run, &counts, &Event::End(counts.values().copied().collect())));
            } else if ends && std::mem::take(&mut run.stale) {
                edges.push((PROJECT, CatalogEdit::Job(run.record.clone())));
            }
            edges.extend(run.edges.edits(*job, &counts, mine.map(|p| &p.part)));
        }
        let job_edits = ending.iter().map(|j| (PROJECT, CatalogEdit::Job(j.clone())));
        (ending.clone(), job_edits.chain(edges).collect())
    }

    fn terminal(&self, run: &crate::Run, counts: &BTreeMap<String, Count>, event: &Event) -> Job {
        let status = crate::jobs::next(self.jobs.state(run.record.id).unwrap_or(JobState::Running), event);
        let error = if let Event::Fail(why, _) = event { Some(why.clone()) } else { None };
        let (finished, progress) =
            (Some(crate::jobs::now()), Some(crate::metrics::final_counts(run, counts)));
        Job { status, finished, error, progress, ..run.record.clone() }
    }

    pub(crate) fn recorded(&self, ended: Vec<Job>) {
        let mut runs = self.runs.lock().unwrap();
        ended.into_iter().for_each(|j| _ = runs.get_mut(&j.id).map(|r| r.record = j));
    }
}

async fn tried<T, F: Future<Output = Result<T>>>(mut f: impl FnMut() -> F) -> Result<T> {
    let mut wait = std::time::Duration::from_millis(50);
    for _ in 1..5 {
        match f().await {
            Err(_) => tokio::time::sleep(wait).await,
            done => return done,
        }
        wait *= 2;
    }
    f().await
}

pub(crate) fn tally(counts: &mut BTreeMap<String, Count>, c: &fg_model::part::CellFile) -> u64 {
    let count = counts.entry(c.column.clone()).or_default();
    count.done += c.rows.saturating_sub(c.failed + c.refs);
    (count.cached, count.failed) = (count.cached + c.refs, count.failed + c.failed);
    count.done
}

#[cfg(test)]
#[path = "tests/fence.rs"]
mod tests;
