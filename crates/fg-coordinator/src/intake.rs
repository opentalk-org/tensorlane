//! Intake of publish parts. Each generation publishes one stream per table, `(gen, table)`, with
//! `seq` 1, 2, … Parts wait here until a round commits a prefix of their stream.
//!
//! - A resend of a committed seq gets the committed answer before the generation check (D-n1), so
//!   a node that lost an ack learns it even after its generation was fenced.
//! - A fence fixes each stream's frontier at what it has received; later parts are refused.
//! - Acks are cumulative per stream (`committed seq`), and say when the generation's id block is
//!   half used, so the ack can carry the next block.
//! - Committed files per generation are a low-water id plus the ids committed above it. Ids are
//!   used in grant order, so the ids above the low water are those of parts committed ahead of an
//!   earlier one: at most an outbox window. No state grows with the rows or parts committed.
//! - A generation stays open while a round holds any of its parts, even once its lease ended, so
//!   a stop or relet never closes it under a committing round.

use crate::blocks::IdGrant;
use crate::validate::At;
use fg_model::ids::{FileId, GenId, JobId, Key, TableId};
use fg_model::wire::{Committed, Part};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::Range;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Answer {
    Queued,
    /// The stream is committed up to this seq.
    Committed(u64),
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, thiserror::Error)]
pub enum Refusal {
    #[error("generation {0} is fenced")]
    Fenced(GenId),
    #[error("generation {0} holds no lease")]
    Unknown(GenId),
    #[error("part {seq} out of order: the stream expects {next}")]
    Gap { seq: u64, next: u64 },
}

/// A cumulative ack of one stream.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Ack {
    pub seq: u64,
    /// The generation's id block is half used: the ack carries a new block.
    pub refill: bool,
}

/// A publish stream `(gen, table)`.
pub type StreamId = (GenId, TableId);

/// A received part with its `_id` hashes (`Msg::Ids`, sorted) and the `_id` version its writer
/// probed.
#[derive(Clone, Debug)]
pub struct Pending {
    pub part: Part,
    pub ids: Vec<(Key, At)>,
    pub probed: u64,
}

impl From<Part> for Pending {
    fn from(part: Part) -> Pending {
        Pending { part, ids: vec![], probed: 0 }
    }
}

#[derive(Default)]
pub(crate) struct Stream {
    pub(crate) committed: u64,
    received: u64,
    /// Received, uncommitted parts in seq order.
    pub(crate) pending: Vec<Pending>,
}

/// Committed file ids of one generation: every granted id below `low` (in grant order), plus
/// `above`; `low` is `None` once every granted id is committed.
#[derive(Default)]
pub(crate) struct Files {
    pub(crate) low: Option<u64>,
    pub(crate) above: BTreeSet<u64>,
}

struct Gen {
    job: JobId,
    fenced: bool,
    grant: IdGrant,
    files: Files,
    /// The highest file id committed.
    used: u64,
    asking: bool,
    streams: BTreeMap<TableId, Stream>,
    /// The last seq of each stream, once the lease ended.
    last: Option<BTreeMap<TableId, u64>>,
    /// Streams with parts taken by a round still in flight: the gen stays open until they settle.
    in_round: usize,
}

#[derive(Default)]
pub struct Intake {
    gens: HashMap<GenId, Gen>,
}

impl Intake {
    /// Opens the streams of a new lease's generation.
    pub fn lease(&mut self, g_id: GenId, job: JobId, grant: IdGrant) {
        let files = Files { low: grant.first(), above: BTreeSet::new() };
        let streams = BTreeMap::new();
        let g = Gen {
            job,
            fenced: false,
            grant,
            files,
            used: 0,
            asking: false,
            streams,
            last: None,
            in_round: 0,
        };
        self.gens.insert(g_id, g);
    }

    pub fn accept(&mut self, p: impl Into<Pending>) -> Result<Answer, Refusal> {
        let p = p.into();
        let part = &p.part;
        let g = self.gens.get_mut(&part.generation).ok_or(Refusal::Unknown(part.generation))?;
        let s = g.streams.get(&part.table);
        let (committed, received) = s.map_or((0, 0), |s| (s.committed, s.received));
        if part.seq <= committed {
            return Ok(Answer::Committed(committed));
        }
        if part.seq <= received {
            return Ok(Answer::Queued);
        }
        if g.fenced {
            return Err(Refusal::Fenced(part.generation));
        }
        if part.seq != received + 1 {
            return Err(Refusal::Gap { seq: part.seq, next: received + 1 });
        }
        let s = g.streams.entry(part.table).or_default();
        s.received = part.seq;
        s.pending.push(p);
        Ok(Answer::Queued)
    }

    /// Refuses the generation's parts beyond what it has received. Returns the frontier, the
    /// received seq of each stream, the first time only: a gen is fenced once.
    pub fn fence(&mut self, g_id: GenId) -> Option<Vec<(TableId, u64)>> {
        let g = self.gens.get_mut(&g_id).filter(|g| !g.fenced)?;
        g.fenced = true;
        Some(g.streams.iter().map(|(t, s)| (*t, s.received)).collect())
    }

    pub fn fenced(&self, g_id: GenId) -> bool {
        self.gens.get(&g_id).is_some_and(|g| g.fenced)
    }

    pub fn job(&self, g_id: GenId) -> Option<JobId> {
        self.gens.get(&g_id).map(|g| g.job)
    }

    pub fn gens_of(&self, job: JobId) -> Vec<GenId> {
        self.gens.iter().filter(|(_, g)| g.job == job).map(|(id, _)| *id).collect()
    }

    /// Records that stream `(gen, table)` is committed up to `seq`, with `files`.
    pub fn committed(&mut self, g_id: GenId, table: TableId, seq: u64, files: &[FileId]) -> Ack {
        let g = self.gens.get_mut(&g_id).expect("a committed stream's generation is open");
        g.streams.entry(table).or_default().committed = seq;
        for f in files {
            g.files.above.insert(f.0);
            g.used = g.used.max(f.0);
        }
        while let Some(low) = g.files.low.filter(|l| g.files.above.remove(l)) {
            g.files.low = g.grant.after(low);
        }
        let refill = !g.asking && g.grant.refill_due(FileId(g.used));
        g.asking |= refill;
        Ack { seq, refill }
    }

    /// Records the block an ack carried.
    pub fn refilled(&mut self, g_id: GenId, ids: Range<u64>) {
        let Some(g) = self.gens.get_mut(&g_id) else { return };
        g.files.low = g.files.low.or(Some(ids.start));
        g.grant.push(ids);
        g.asking = false;
    }

    /// A refill failed: the next ack that finds one due asks again.
    pub(crate) fn unask(&mut self, g_id: GenId) {
        self.gens.get_mut(&g_id).into_iter().for_each(|g| g.asking = false);
    }

    pub fn grant(&self, g_id: GenId) -> Option<&IdGrant> {
        self.gens.get(&g_id).map(|g| &g.grant)
    }

    /// Whether file `id` is committed. An id no open generation holds is committed: a generation
    /// is closed only once all its parts are.
    pub fn is_committed(&self, id: FileId) -> bool {
        let Some(g) = self.gens.values().find(|g| g.grant.holds(id)) else { return true };
        g.files.above.contains(&id.0) || g.files.low.is_none_or(|l| id.0 < l)
    }

    /// Every live dep of a pending part on another open gen's file: `(consumer, producer, file)`.
    pub(crate) fn deps(&self) -> Vec<(GenId, GenId, FileId)> {
        let mut out = vec![];
        for (c, g) in &self.gens {
            for f in g.streams.values().flat_map(|s| &s.pending).flat_map(|p| &p.part.deps) {
                let producer = self.gens.iter().find(|(p, pg)| *p != c && pg.grant.holds(*f));
                out.extend(producer.map(|(p, _)| (*c, *p, *f)));
            }
        }
        out
    }

    /// Whether file `f` of gen `g` is inside its frontier: committed, or received in a part.
    pub(crate) fn within(&self, g_id: GenId, f: FileId) -> bool {
        let Some(g) = self.gens.get(&g_id) else { return true };
        let mut parts = g.streams.values().flat_map(|s| &s.pending).map(|p| &p.part);
        self.is_committed(f)
            || parts.any(|p| p.cells.iter().any(|c| c.id == f) || p.files.iter().any(|d| d.id == f))
    }

    pub(crate) fn streams(&self) -> impl Iterator<Item = (StreamId, &Stream)> {
        let streams = self.gens.iter().flat_map(|(id, g)| g.streams.iter().map(move |(t, s)| ((*id, *t), s)));
        streams.filter(|(_, s)| !s.pending.is_empty())
    }

    /// The PUTs of `files`, named pending by part `seq` of `stream`, landed (O-R9).
    pub(crate) fn landed(&mut self, (g_id, table): StreamId, l: &fg_model::wire::Landed) {
        let parts = self.gens.get_mut(&g_id).and_then(|g| g.streams.get_mut(&table)).map(|s| &mut s.pending);
        if let Some(p) = parts.into_iter().flatten().find(|p| p.part.seq == l.seq) {
            p.part.pending.retain(|f| !l.files.contains(f));
        }
    }

    /// Removes the first `n` pending parts of `stream`.
    pub(crate) fn take(&mut self, (g_id, table): StreamId, n: usize) -> Vec<Pending> {
        let Some(g) = self.gens.get_mut(&g_id) else { return vec![] };
        let parts: Vec<Pending> =
            g.streams.get_mut(&table).map(|s| s.pending.drain(..n).collect()).unwrap_or_default();
        g.in_round += usize::from(!parts.is_empty());
        parts
    }

    /// Drops the parts a fenced gen published that could not close.
    pub(crate) fn drop_pending(&mut self, g_id: GenId) {
        for s in self.gens.get_mut(&g_id).into_iter().flat_map(|g| g.streams.values_mut()) {
            s.pending.clear();
        }
    }

    /// The committed state of stream `(g, table)`, for notices.
    pub(crate) fn state(&self, g_id: GenId, table: TableId) -> Option<Committed> {
        let g = self.gens.get(&g_id)?;
        let (seq, low, above) =
            (g.streams.get(&table)?.committed, g.files.low, g.files.above.iter().copied().collect());
        Some(Committed { generation: g_id, table, seq, low, above })
    }

    /// Puts parts a round took and did not commit back in front of their stream.
    /// A round is done with the parts it took of stream `id`, committed or not.
    pub(crate) fn settle(&mut self, (g_id, _): StreamId) {
        if let Some(g) = self.gens.get_mut(&g_id) {
            g.in_round = g.in_round.saturating_sub(1);
        }
    }

    pub(crate) fn untake(&mut self, (g_id, table): StreamId, parts: Vec<Pending>) {
        let Some(s) = self.gens.get_mut(&g_id).and_then(|g| g.streams.get_mut(&table)) else { return };
        s.pending.splice(0..0, parts);
    }

    /// The stream takes parts again from `from`: its queued parts at or after it are dropped (their
    /// seqs are returned) and a part `from` is the next it accepts.
    pub(crate) fn rewind(&mut self, (g_id, table): StreamId, from: u64) -> Vec<u64> {
        let Some(s) = self.gens.get_mut(&g_id).and_then(|g| g.streams.get_mut(&table)) else { return vec![] };
        let dropped = s.pending.iter().map(|p| p.part.seq).filter(|q| *q >= from).collect();
        s.pending.retain(|p| p.part.seq < from);
        s.received = s.received.min(from - 1);
        dropped
    }

    /// Bytes of uncommitted files of `g_id`.
    pub fn pending_bytes(&self, g_id: GenId) -> u64 {
        let Some(g) = self.gens.get(&g_id) else { return 0 };
        g.streams.values().flat_map(|s| &s.pending).map(|p| part_bytes(&p.part)).sum()
    }

    /// The last seq received on each stream of `g_id`.
    pub(crate) fn received(&self, g_id: GenId) -> BTreeMap<TableId, u64> {
        let streams = self.gens.get(&g_id).into_iter().flat_map(|g| &g.streams);
        streams.map(|(t, s)| (*t, s.received)).collect()
    }

    /// Records the last seq of each stream of an ended lease.
    pub fn end(&mut self, g_id: GenId, last: BTreeMap<TableId, u64>) {
        if let Some(g) = self.gens.get_mut(&g_id) {
            g.last = Some(last);
        }
    }

    /// Closes and returns every ended generation whose streams are committed to their last seq,
    /// with its job and the tables it published to.
    pub fn drained(&mut self) -> Vec<(GenId, JobId, Vec<TableId>)> {
        let done = |g: &Gen| {
            let committed = |(t, seq): (&TableId, &u64)| g.streams.get(t).map_or(0, |s| s.committed) >= *seq;
            g.in_round == 0 && g.last.as_ref().is_some_and(|last| last.iter().all(committed))
        };
        let ids: Vec<GenId> = self.gens.iter().filter(|(_, g)| done(g)).map(|(id, _)| *id).collect();
        let close = |g: Gen| (g.job, g.streams.into_keys().collect());
        ids.into_iter()
            .map(|id| (id, close(self.gens.remove(&id).expect("listed"))))
            .map(|(id, (j, t))| (id, j, t))
            .collect()
    }

    /// How many gens `job` has, if every one drains once `kept` (stream → last seq) commits.
    pub fn ends(&self, job: JobId, kept: &BTreeMap<StreamId, u64>) -> Option<usize> {
        let mut n = 0;
        for (id, g) in self.gens.iter().filter(|(_, g)| g.job == job) {
            let at = |t: &TableId| kept.get(&(*id, *t)).copied().max(g.streams.get(t).map(|s| s.committed));
            let taken = kept.keys().filter(|k| k.0 == *id).count();
            let last = g.last.as_ref()?;
            (g.in_round == taken && last.iter().all(|(t, seq)| at(t).unwrap_or(0) >= *seq)).then_some(())?;
            n += 1;
        }
        Some(n)
    }

    #[cfg(test)]
    pub(crate) fn files(&self, g_id: GenId) -> &Files {
        &self.gens[&g_id].files
    }
}

impl crate::Shared {
    /// Takes a part from a writer; the ack follows the round that commits it.
    pub(crate) fn publish(&self, part: Pending) -> Result<Answer, Refusal> {
        let mut intake = self.intake.lock().unwrap();
        let pending = intake.pending_bytes(part.part.generation) + part_bytes(&part.part);
        let ask = crate::round::trigger(&part.part, pending, self.config.window);
        let answer = intake.accept(part)?;
        drop(intake);
        if let (Answer::Queued, Some(why)) = (answer, ask) {
            self.kick(why);
        }
        Ok(answer)
    }

    /// Parts waiting on these PUTs may commit now (O-R9).
    pub(crate) fn landed(&self, stream: StreamId, l: &fg_model::wire::Landed) {
        self.intake.lock().unwrap().landed(stream, l);
        self.kick(crate::round::Trigger::Now);
    }
}

/// Bytes of the files a part writes.
pub fn part_bytes(p: &Part) -> u64 {
    p.cells.iter().map(|c| c.size).chain(p.files.iter().map(|f| f.size)).sum()
}

#[cfg(test)]
#[path = "tests/intake.rs"]
pub(crate) mod tests;

/// Adds a committed cell file to its column's count; the column's done count after it.
pub(crate) fn tally(counts: &mut BTreeMap<String, crate::jobs::Count>, c: &fg_model::part::CellFile) -> u64 {
    let count = counts.entry(c.column.clone()).or_default();
    count.done += c.rows.saturating_sub(c.failed + c.refs);
    (count.cached, count.failed) = (count.cached + c.refs, count.failed + c.failed);
    count.done
}

impl crate::Shared {
    /// The terminal records of the jobs `kept` ends: they ride the round's manifest, so a job's
    /// outputs and its end become durable together (contracts §8.16).
    pub(crate) fn ending(
        &self,
        kept: &[(StreamId, Vec<Pending>)],
        jobs: &HashMap<StreamId, JobId>,
    ) -> Vec<fg_model::record::Job> {
        let last: BTreeMap<StreamId, u64> =
            kept.iter().filter_map(|(id, ps)| Some((*id, ps.last()?.part.seq))).collect();
        let (intake, runs) = (self.intake.lock().unwrap(), self.runs.lock().unwrap());
        let mut out = vec![];
        for job in jobs.values().collect::<BTreeSet<_>>() {
            let Some(run) = runs.get(job).filter(|r| intake.ends(*job, &last) == Some(r.open)) else {
                continue;
            };
            let mut counts = run.counts.clone();
            let mine = kept.iter().filter(|(id, _)| jobs[id] == *job).flat_map(|(_, ps)| ps);
            mine.flat_map(|p| &p.part.cells).for_each(|c| _ = tally(&mut counts, c));
            let running = self.jobs.state(*job).unwrap_or(fg_model::record::JobState::Running);
            let status = crate::jobs::next(running, &crate::jobs::Event::End(counts.into_values().collect()));
            let finished = Some(crate::jobs::now());
            out.push(fg_model::record::Job { status, finished, error: None, ..run.record.clone() });
        }
        out
    }

    /// Marks `ended` recorded: `finish` writes their records again only if they end otherwise.
    pub(crate) fn recorded(&self, ended: Vec<fg_model::record::Job>) {
        let mut runs = self.runs.lock().unwrap();
        ended.into_iter().for_each(|j| _ = runs.get_mut(&j.id).map(|r| r.record = j));
    }
}
