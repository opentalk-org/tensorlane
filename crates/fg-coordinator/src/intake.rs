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

/// A received part with its `_id` hashes (`Msg::Ids`, sorted) and the `_id` version it probed.
#[derive(Clone, Debug)]
pub struct Pending {
    pub part: Part,
    pub ids: Vec<(Key, At)>,
    pub probed: u64,
}

/// The parts a round took, per stream.
pub type Taken = [(StreamId, Vec<Pending>)];

impl From<Part> for Pending {
    fn from(part: Part) -> Pending {
        Pending { part, ids: vec![], probed: 0 }
    }
}

#[derive(Default)]
pub(crate) struct Stream {
    pub(crate) committed: u64,
    received: u64,
    /// The seq of the lease's final part on it (`Part::last`), once received.
    last: Option<u64>,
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
    /// How many final parts the lease sends (`Part::last`), once one arrived.
    finals: Option<u32>,
    /// The gens of a rank group spread over nodes (`Region.deal`): their final parts commit together.
    group: Vec<GenId>,
}

impl Gen {
    /// Whether every final part of the lease arrived.
    fn finals_in(&self) -> bool {
        self.finals.is_some_and(|n| self.streams.values().filter(|s| s.last.is_some()).count() == n as usize)
    }
}

#[derive(Default)]
pub struct Intake {
    gens: HashMap<GenId, Gen>,
    /// Fragments of appends in commit that followers read early (`Shared::append`): uncommitted.
    pub(crate) editing: BTreeSet<FileId>,
    /// The newest `ABANDONED` such fragments whose append failed: a part that read one never commits.
    abandoned: BTreeSet<FileId>,
}

const ABANDONED: usize = 4096;

impl Intake {
    /// Opens the streams of a new lease's generation.
    pub fn lease(&mut self, g_id: GenId, job: JobId, grant: IdGrant) {
        let (files, streams) = (Files { low: grant.first(), above: BTreeSet::new() }, BTreeMap::new());
        let (fenced, asking, group, last, finals, used, in_round) = (false, false, vec![], None, None, 0, 0);
        let g = Gen { job, fenced, grant, files, used, asking, streams, last, in_round, finals, group };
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
        (s.received, s.last) = (part.seq, s.last.or(part.last.map(|_| part.seq)));
        g.finals = g.finals.or(part.last);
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

    /// The append of `files` failed: the parts that read them are cut now (`unread`) or on arrival.
    pub(crate) fn abandon(&mut self, files: &BTreeSet<FileId>) -> Vec<GenId> {
        self.editing.retain(|f| !files.contains(f));
        self.abandoned.extend(files);
        while self.abandoned.len() > ABANDONED {
            self.abandoned.pop_first();
        }
        self.unread(files)
    }

    /// Whether `part` read the fragment of a failed append.
    pub(crate) fn reads_abandoned(&self, part: &Part) -> bool {
        part.deps.iter().any(|d| self.abandoned.contains(d))
    }

    /// Drops every pending part that read one of `lost` (a fenced producer's files that will never
    /// commit), and the later parts of its stream: they leave the frontier, so the relet redoes them.
    /// Returns the gens it cut.
    pub(crate) fn unread(&mut self, lost: &BTreeSet<FileId>) -> Vec<GenId> {
        let mut cut = vec![];
        for (g, s) in self.gens.iter_mut().flat_map(|(g, x)| x.streams.values_mut().map(move |s| (*g, s))) {
            if let Some(i) = s.pending.iter().position(|p| p.part.deps.iter().any(|d| lost.contains(d))) {
                s.received = s.pending[i].part.seq - 1;
                s.pending.truncate(i);
                cut.push(g);
            }
        }
        cut
    }

    pub fn fenced(&self, g_id: GenId) -> bool {
        self.gens.get(&g_id).is_some_and(|g| g.fenced)
    }

    pub fn in_round(&self, g_id: GenId) -> usize {
        self.gens.get(&g_id).map_or(0, |g| g.in_round)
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
        g.files.above.extend(files.iter().map(|f| f.0));
        g.used = files.iter().fold(g.used, |used, f| used.max(f.0));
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
        let g = self.gens.values().find(|g| g.grant.holds(id));
        g.map_or(!self.editing.contains(&id), |g| {
            g.files.above.contains(&id.0) || g.files.low.is_none_or(|l| id.0 < l)
        })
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
        let streams = self.gens.get_mut(&g_id).into_iter().flat_map(|g| g.streams.values_mut());
        streams.for_each(|s| s.pending.clear());
    }

    /// The committed state of stream `(g, table)`, for notices.
    pub(crate) fn state(&self, g_id: GenId, table: TableId) -> Option<Committed> {
        let g = self.gens.get(&g_id)?;
        let (seq, low, above) =
            (g.streams.get(&table)?.committed, g.files.low, g.files.above.iter().copied().collect());
        Some(Committed { generation: g_id, table, seq, low, above })
    }

    /// A round is done with the parts it took of stream `id`, committed or not.
    pub(crate) fn settle(&mut self, (g_id, _): StreamId) {
        self.gens.get_mut(&g_id).into_iter().for_each(|g| g.in_round = g.in_round.saturating_sub(1));
    }

    /// Puts parts a round took and did not commit back in front of their stream.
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
        (s.received, s.last) = (s.received.min(from - 1), s.last.filter(|l| *l < from));
        dropped
    }

    /// The last seq received on each stream of `g_id`.
    pub(crate) fn received(&self, g_id: GenId) -> BTreeMap<TableId, u64> {
        let streams = self.gens.get(&g_id).into_iter().flat_map(|g| &g.streams);
        streams.map(|(t, s)| (*t, s.received)).collect()
    }

    /// Whether a round must leave `stream` for now: it holds a final part, and a sibling's is still
    /// to come, of its lease or of a lease of its group (a round takes them all together).
    pub(crate) fn holds(&self, (g_id, table): StreamId) -> bool {
        let Some(g) = self.gens.get(&g_id) else { return false };
        let open = |m: &Gen| !m.fenced && m.last.is_none() && !m.finals_in();
        let mut group = g.group.iter().filter_map(|m| self.gens.get(m));
        g.streams.get(&table).is_some_and(|s| s.last.is_some()) && (!g.finals_in() || group.any(open))
    }

    /// Makes `gens` one group: none of their final parts commits before all of them are in.
    pub(crate) fn group(&mut self, gens: &[GenId]) {
        gens.iter().for_each(|g| self.gens.get_mut(g).into_iter().for_each(|x| x.group = gens.to_vec()));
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
        let close = |id: GenId, g: Gen| (id, g.job, g.streams.into_keys().collect());
        ids.into_iter().map(|id| close(id, self.gens.remove(&id).expect("listed"))).collect()
    }

    /// How many gens `job` has, if every one drains once `kept` (stream → last seq) commits.
    pub fn ends(&self, job: JobId, kept: &BTreeMap<StreamId, u64>) -> Option<usize> {
        let mut n = 0;
        for (id, g) in self.gens.iter().filter(|(_, g)| g.job == job) {
            let at = |t: &TableId| kept.get(&(*id, *t)).copied().max(g.streams.get(t).map(|s| s.committed));
            let taken = kept.keys().filter(|k| k.0 == *id).count();
            // Ended, or every final part is in: `Ended` itself waits for the acks.
            let finals = g.streams.iter().filter_map(|(t, s)| Some((*t, s.last?)));
            let last = g.last.clone().or_else(|| g.finals_in().then(|| finals.collect()))?;
            (g.in_round == taken && last.iter().all(|(t, seq)| at(t).unwrap_or(0) >= *seq)).then_some(())?;
            n += 1;
        }
        Some(n)
    }

    /// HGDBG (temporary).
    pub(crate) fn hgdbg(&self) -> String {
        let mut out = String::new();
        for (id, g) in &self.gens {
            out += &format!(
                "gen {id:?} job {:?} fenced {} last {:?} finals {:?} in_round {} group {:?}\n",
                g.job, g.fenced, g.last, g.finals, g.in_round, g.group
            );
            for (t, s) in &g.streams {
                let unmet = |p: &Pending| -> Vec<FileId> {
                    p.part.deps.iter().filter(|d| !self.is_committed(**d)).copied().collect()
                };
                let first = s.pending.first().map(|p| (p.part.seq, unmet(p), p.part.pending.clone()));
                out += &format!(
                    "  t {t:?} committed {} received {} last {:?} pending {} first {:?} holds {}\n",
                    s.committed,
                    s.received,
                    s.last,
                    s.pending.len(),
                    first,
                    self.holds((*id, *t))
                );
            }
        }
        out
    }

    /// Bytes of the files `g_id`'s uncommitted parts write.
    pub(crate) fn pending_bytes(&self, g_id: GenId) -> u64 {
        let streams = self.gens.get(&g_id).into_iter().flat_map(|g| g.streams.values());
        streams.flat_map(|s| &s.pending).map(|p| part_bytes(&p.part)).sum()
    }

    #[cfg(test)]
    pub(crate) fn files(&self, g_id: GenId) -> &Files {
        &self.gens[&g_id].files
    }
}

/// Bytes of the files a part writes.
pub(crate) fn part_bytes(p: &Part) -> u64 {
    p.cells.iter().map(|c| c.size).chain(p.files.iter().map(|f| f.size)).sum()
}

#[cfg(test)]
#[path = "tests/intake.rs"]
pub(crate) mod tests;
