//! Fences, once per generation (core-model §3 step 5). A fence refuses the gen's later parts and
//! sends one `Fence` on its lease stream and in the next notice; a second fence of the same gen
//! (a job failed by two parallel rounds, a cancel racing a node loss) is a no-op.
//!
//! - A cancel or a failed job is a fence with no frontier: the gen's pending parts never commit.
//! - A lost node's gens keep what they published up to their frontier (the parts received):
//!   the next round commits what can close. Once a round that started after the fence has ended
//!   and no round holds the gen's parts (rounds end out of order), what is still pending cannot
//!   close and is dropped, and the gen is relet: a new gen with the same work rebuilds from the
//!   committed state at a new lease version, so coverage and the cache skip what the lost gen committed.

use crate::jobs::{Count, Event};
use crate::{Shared, facts, leases::Stealing, round::Trigger};
use fg_logic::fence::{Dep, Producer, cascade};
use fg_logic::ir::LeaseIr;
use fg_model::Result;
use fg_model::ids::{FileId, GenId, JobId, TableId};
use fg_model::record::{Job, JobState};
use fg_model::wire::{Fence, Lease, Msg, Notice, Work};
use fg_store::reconcile::{CatalogEdit, PROJECT};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Why {
    /// Cancelled, or its job failed: no frontier, no relet.
    Cancel,
    /// Its node is gone: keep the frontier, relet.
    Lost,
}

/// The fence message: a cancel has no frontier.
pub(crate) fn message(g: GenId, why: Why, received: Vec<(fg_model::ids::TableId, u64)>) -> Fence {
    Fence { generation: g, frontier: (why == Why::Lost).then_some(received) }
}

/// How the files of `lease` are addressed: a per-row lease's cell runs are recomputed at the
/// same addresses by any gen; every other lease writes `[block, i]` files.
fn producer(lease: &Lease) -> Producer {
    let Work::Graph(ir) = &lease.work else { return Producer::Block };
    let per_row = LeaseIr::decode(ir).is_ok_and(|ir| facts::columns_of(&ir.graph, &ir.run).is_some());
    if per_row { Producer::Readdressable } else { Producer::Block }
}

/// Whether a gen fenced while round `fenced_at` was the latest started may be relet now that
/// round `ended` has ended (that round took every part that could close) and no round holds its parts.
pub(crate) fn relet_due(fenced_at: u64, ended: u64, in_round: usize) -> bool {
    ended > fenced_at && in_round == 0
}

impl Shared {
    /// Fences `g` and every gen the cascade reaches from it, each once: its rank group and the
    /// readers of its files beyond its frontier. The group, and the job's own gens under a cancel,
    /// share `why`; other readers are lost and relet.
    pub(crate) async fn fence(&self, g: GenId, why: Why) {
        let (reached, lost) = self.cascade(g, why);
        self.intake.lock().unwrap().unread(&lost); // they are fenced with the cascade
        for (h, why) in reached {
            self.fence_one(h, why).await;
        }
    }

    /// The gens fenced with `g`, and the files of theirs beyond their frontiers that others read.
    fn cascade(&self, g: GenId, why: Why) -> (Vec<(GenId, Why)>, BTreeSet<FileId>) {
        let deps = self.intake.lock().unwrap().deps();
        let (deps, groups) = {
            let fleet = self.fleet.lock().unwrap();
            let kind = |p: GenId| fleet.leases.get(&p).map_or(Producer::Block, |h| producer(&h.lease));
            let deps = deps.into_iter().map(|(consumer, producer, file)| Dep {
                consumer,
                producer,
                file,
                kind: kind(producer),
            });
            (deps.collect::<Vec<_>>(), fleet.groups.clone())
        };
        let intake = self.intake.lock().unwrap();
        let within = |p: GenId, f| match (p == g, why) {
            (true, Why::Cancel) => intake.is_committed(f),
            _ => intake.within(p, f),
        };
        let job = intake.job(g);
        let kin = |h: GenId| groups.iter().any(|m| m.contains(&g) && m.contains(&h));
        let reached = cascade(&[g], &deps, &groups, within);
        let lost = deps.iter().filter(|d| reached.contains(&d.producer) && d.kind == Producer::Block);
        let lost = lost.filter(|d| !within(d.producer, d.file)).map(|d| d.file).collect();
        let same = |h: GenId| h == g || kin(h) || (why == Why::Cancel && intake.job(h) == job);
        (reached.into_iter().map(|h| (h, if same(h) { why } else { Why::Lost })).collect(), lost)
    }

    /// Fences one gen once; later calls do nothing.
    async fn fence_one(&self, g: GenId, why: Why) {
        let Some(received) = self.intake.lock().unwrap().fence(g) else { return };
        let fence = message(g, why, received);
        // Its in-flight steal is cancelled: an answer is ignored, and the relet takes the whole region.
        // It is never asked again: a silent node's stream would hold the ask, and the release after it.
        if let Some(Stealing::Asking(ask)) = self.fleet.lock().unwrap().stealing.insert(g, Stealing::Fenced) {
            ask.abort();
        }
        // Its readers drop its edges (core-model §3.5.5), so a partitioned zombie never holds them;
        // they and its streams are read now, before a relet may release the gen.
        let writes = self.fleet.lock().unwrap().leases.get(&g).map(|h| facts::writes(&h.lease));
        let writes = writes.unwrap_or_default();
        let readers = self.fleet.lock().unwrap().readers(&writes, g, &Msg::Fence(fence.clone()));
        let streams = if why == Why::Lost { self.streams_of(g) } else { vec![] };
        if why == Why::Lost {
            let at = self.started.load(std::sync::atomic::Ordering::Relaxed);
            self.fleet.lock().unwrap().relets.push((g, at));
        }
        if let Some(stream) = self.lease_stream(g) {
            // A silent node may hold no credit: the notice carries the fence too.
            let send = stream.send(Msg::Fence(fence.clone()));
            let _ = tokio::time::timeout(self.config.beat, send).await;
        }
        for (reader, msg) in readers {
            let _ = tokio::time::timeout(self.config.beat, reader.send(msg)).await;
        }
        for s in streams {
            s.fail("its generation is fenced").await; // a send its silent node holds fails now, not never
        }
        self.notify(Notice { fences: vec![fence], ..Notice::default() });
    }

    /// A node's link is gone: its gens are fenced with their frontiers and wait for relets.
    pub(crate) async fn node_lost(self: &Arc<Self>, node: u64) {
        let (gens, hello): (Vec<GenId>, _) = {
            let mut fleet = self.fleet.lock().unwrap();
            let gone = fleet.nodes.remove(&node);
            gone.map(|n| (n.leases.into_iter().collect(), n.hello)).unwrap_or_default()
        };
        if let Some(h) = hello {
            let _ = self.catalog.put(&[crate::metrics::node_row(&h, false)]).await;
        }
        for g in gens {
            self.fence(g, Why::Lost).await;
        }
        self.kick(Trigger::Now);
    }

    /// Relets every lost gen whose closable parts have had a round: its other parts are dropped,
    /// it drains, and a new gen takes its work.
    pub(crate) async fn relet_ready(self: &Arc<Self>, ended: u64) {
        let ended = self.ended.fetch_max(ended, std::sync::atomic::Ordering::Relaxed).max(ended);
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
            let Some(job) = job.filter(open) else { continue };
            let Some(mut lease) = lease else { continue };
            let relet: Vec<&Lease> = fresh.iter().map(|f: &(GenId, Lease)| &f.1).collect();
            lease.inputs.retain(|i| self.fleet.lock().unwrap().written(job, i.table, &relet));
            match self.relet(lease).await {
                Ok(new) => fresh.push((g, new)),
                Err(e) => self.fail(job, format!("relet of gen {}: {e}", g.0)).await,
            }
        }
        // The ranks of one group go out together, in rank order.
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

    /// `old`'s work under a new gen at the current heads, its intake open, ready to grant.
    pub(crate) async fn relet(&self, old: Lease) -> Result<Lease> {
        let mut lease = old;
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
}

impl Shared {
    /// Refuses the parts of client writer `tag` that failed validation.
    pub(crate) async fn refuse_writer(&self, tag: JobId, why: &str) {
        let gens: Vec<GenId> = {
            let writers = self.writers.lock().unwrap();
            writers.iter().filter(|(_, j)| **j == tag).map(|(g, _)| *g).collect()
        };
        for g in gens {
            let received = self.intake.lock().unwrap().received(g);
            for (t, seq) in received {
                let invalid = (fg_model::wire::ErrorKind::Invalid, why);
                crate::round::refuse(self, (g, t), vec![seq], invalid, &vec![]).await;
            }
        }
    }
}

/// How jobs end: failed, stopped or finished.
impl Shared {
    pub(crate) async fn fail(&self, job: JobId, why: String) {
        self.fail_by(job, why, None).await
    }

    /// The op lease `g` runs, when it runs one: a failed lease's failure is that op's.
    fn lease_op(&self, g: GenId) -> Option<String> {
        use fg_logic::ir::Name;
        let fleet = self.fleet.lock().unwrap();
        let ir = match fleet.leases.get(&g).map(|h| &h.lease.work) {
            Some(Work::Graph(ir)) => LeaseIr::decode(ir).ok()?,
            _ => return None,
        };
        let op = |n: &Name| Some(crate::op_spec(ir.graph.nodes.get(n)?)?.name.clone());
        let mut ops: std::collections::BTreeSet<String> = ir.run.iter().filter_map(op).collect();
        ops.pop_first().filter(|_| ops.is_empty())
    }

    /// Fails the job by its gen `g`'s failure, naming the op of `g`'s lease.
    pub(crate) async fn fail_gen(&self, job: JobId, g: GenId, message: &str) {
        let op = self.lease_op(g);
        self.fail_by(job, format!("gen {}: {message}", g.0), op).await
    }

    /// Fails the job by `op`'s failure (its `fg.errors` row names it).
    pub(crate) async fn fail_by(&self, job: JobId, why: String, op: Option<String>) {
        self.refuse_writer(job, &why).await;
        self.stop(job, Event::Fail(why, op)).await;
    }

    /// Fences the job's generations (once each, no frontier) and ends it.
    pub(crate) async fn stop(&self, job: JobId, event: Event) {
        let gens = self.intake.lock().unwrap().gens_of(job);
        for g in gens {
            self.fence(g, Why::Cancel).await;
            self.intake.lock().unwrap().end(g, BTreeMap::new());
        }
        self.finish(job, event).await;
    }

    /// Records the job's terminal state; `wait` reports a record that could not be stored.
    pub(crate) async fn finish(&self, job: JobId, event: Event) {
        let Some(run) = self.runs.lock().unwrap().remove(&job) else { return };
        self.claims.lock().unwrap().retain(|_, (j, _)| *j != job);
        let record = self.terminal(&run, &run.counts, &event);
        let (state, reason) = (record.status, record.error.clone());
        if let (Some(why), Event::Fail(_, op)) = (&reason, &event) {
            let _ = self.record_failure(job, why, op.as_deref()).await; // the job's state says it failed
        }
        let code = self.store_owed(run.record.bundle.as_deref()).await; // before the job's record
        // Recorded in the store before `wait` hears of it: a recovered host still reports it. A
        // job whose last round carried its end (`ending`) is recorded already.
        let stored = match run.record.status == state && reason.is_none() {
            true => Ok(()),
            false => {
                let edges = run.edges.edits(job, &run.counts, std::iter::empty());
                let edit = (PROJECT, CatalogEdit::Job(record));
                crate::blocks::edit(self, std::iter::once(edit).chain(edges).collect()).await
            }
        };
        self.settle_job(job, state, reason, code.and(stored));
    }

    /// Settles `job` in `state` for `wait` (`stored`: whether its record is durable), then notifies.
    pub(crate) fn settle_job(&self, job: JobId, state: JobState, why: Option<String>, stored: Result<()>) {
        let state = self.jobs.settle(job, state, why, stored);
        self.notify(Notice { jobs: vec![(job, state)], ..Notice::default() });
    }

    /// Stores a job that failed as it started (`why`): its `fg.errors` row, then its record.
    pub(crate) async fn record_failed(&self, record: Job, why: String) -> Result<()> {
        tried(|| self.record_failure(record.id, &why, None)).await?;
        let (status, finished) = (JobState::Failed, Some(crate::jobs::now()));
        let record = Job { status, finished, error: Some(why), ..record };
        let edit = || (PROJECT, CatalogEdit::Job(record.clone()));
        tried(|| crate::blocks::defer(self, vec![edit()])).await.map(drop)
    }

    /// The `fg.errors` row of a job failure no row or call owns (`why`), naming the `op` whose
    /// lease failed when there is one, in a round of its own.
    pub(crate) async fn record_failure(&self, job: JobId, why: &str, op: Option<&str>) -> Result<()> {
        use arrow_array::{ArrayRef, RecordBatch, StringArray};
        use fg_store::{system::ERRORS, tables::Change};
        let t = fg_store::system::system_table(&self.catalog, ERRORS).await?;
        let text = |v: &str| Arc::new(StringArray::from(vec![v.to_owned()])) as ArrayRef;
        let records = RecordBatch::try_from_iter([
            ("_id", text(&job.to_string())),
            ("error_type", text("JobFailed")),
            ("message", text(&fg_model::user_text(why))),
            ("op", Arc::new(StringArray::from(vec![op])) as ArrayRef),
        ])?;
        let block = self.blocks.block(t).await?;
        let rows = fg_store::system::dataset_rows(ERRORS, &records, job, (block, 0))?;
        let id = fg_model::ids::FileId(self.blocks.files(1).await?.start);
        let file = fg_store::tables::write_fragment(&self.store, t, id, &rows).await?;
        let _lock = self.locks.lock([t]).await;
        let change = Change { table: t, files: vec![file], deletes: vec![], job: Some(job) };
        crate::pipeline::commit_tables(self, &[change], Default::default(), &[t].into()).await.map(drop)
    }
}

/// `f`, tried up to 5 times with doubling waits: the store's own retries stop at the first
/// permanent error, and a lost record of why a job failed leaves no trace.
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

/// Adds a committed cell file to its column's count; the column's done count after it.
pub(crate) fn tally(counts: &mut BTreeMap<String, Count>, c: &fg_model::part::CellFile) -> u64 {
    let count = counts.entry(c.column.clone()).or_default();
    count.done += c.rows.saturating_sub(c.failed + c.refs);
    (count.cached, count.failed) = (count.cached + c.refs, count.failed + c.failed);
    count.done
}

impl Shared {
    /// A round's catalog edits: the terminal records of the jobs `kept` ends (when `ends`: they
    /// ride the round's manifest, so a job's outputs and its end become durable together, contracts
    /// §8.16), the records of the others that followed new inputs (`Run::stale`), then the
    /// `fg.edges` rows of each job it commits parts of, with those parts.
    pub(crate) fn round_edits(
        &self,
        kept: &[(crate::intake::StreamId, Vec<crate::intake::Pending>)],
        jobs: &std::collections::HashMap<crate::intake::StreamId, JobId>,
        ends: bool,
    ) -> (Vec<Job>, Vec<(TableId, CatalogEdit)>) {
        let last: BTreeMap<crate::intake::StreamId, u64> =
            kept.iter().filter_map(|(id, ps)| Some((*id, ps.last()?.part.seq))).collect();
        let (intake, mut runs) = (self.intake.lock().unwrap(), self.runs.lock().unwrap());
        let (mut ending, mut edges) = (vec![], vec![]);
        for job in jobs.values().collect::<std::collections::BTreeSet<_>>() {
            let Some(run) = runs.get_mut(job) else { continue };
            let mut counts = run.counts.clone();
            let mine = kept.iter().filter(|(id, _)| jobs[id] == *job).flat_map(|(_, ps)| ps);
            mine.clone().flat_map(|p| &p.part.cells).for_each(|c| _ = tally(&mut counts, c));
            if ends && intake.ends(*job, &last) == Some(run.open) {
                ending.push(self.terminal(run, &counts, &Event::End(counts.values().copied().collect())));
            } else if ends && std::mem::take(&mut run.stale) {
                edges.push((PROJECT, CatalogEdit::Job(run.record.clone()))); // the inputs it followed
            }
            edges.extend(run.edges.edits(*job, &counts, mine.map(|p| &p.part)));
        }
        let jobs = ending.iter().map(|j| (PROJECT, CatalogEdit::Job(j.clone())));
        (ending.clone(), jobs.chain(edges).collect())
    }

    /// The terminal record of `run` on `event`, with `counts`: its state, end time, failure and progress.
    fn terminal(&self, run: &crate::Run, counts: &BTreeMap<String, Count>, event: &Event) -> Job {
        let status = crate::jobs::next(self.jobs.state(run.record.id).unwrap_or(JobState::Running), event);
        let error = if let Event::Fail(why, _) = event { Some(why.clone()) } else { None };
        let (finished, progress) =
            (Some(crate::jobs::now()), Some(crate::metrics::final_counts(run, counts)));
        Job { status, finished, error, progress, ..run.record.clone() }
    }

    /// Marks `ended` recorded: `finish` writes their records again only if they end otherwise.
    pub(crate) fn recorded(&self, ended: Vec<Job>) {
        let mut runs = self.runs.lock().unwrap();
        ended.into_iter().for_each(|j| _ = runs.get_mut(&j.id).map(|r| r.record = j));
    }
}

#[cfg(test)]
#[path = "tests/fence.rs"]
mod tests;
