//! Publish part intake: per-`(gen, table)` seq streams, fencing frontiers, cumulative acks, and id tracking.

use crate::blocks::IdGrant;
use crate::validate::At;
use fg_model::ids::{FileId, GenId, JobId, Key, TableId};
use fg_model::wire::{Committed, Part};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ops::Range;

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Answer {
    Queued,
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

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Ack {
    pub seq: u64,
    pub refill: bool,
}

pub type StreamId = (GenId, TableId);

#[derive(Clone, Debug)]
pub struct Pending {
    pub part: Part,
    pub ids: Vec<(Key, At)>,
    pub probed: u64,
}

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
    last: Option<u64>,
    pub(crate) pending: Vec<Pending>,
}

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
    used: u64,
    asking: bool,
    streams: BTreeMap<TableId, Stream>,
    last: Option<BTreeMap<TableId, u64>>,
    in_round: usize,
    finals: Option<u32>,
    group: Vec<GenId>,
}

impl Gen {
    fn finals_in(&self) -> bool {
        self.finals.is_some_and(|n| self.streams.values().filter(|s| s.last.is_some()).count() == n as usize)
    }
}

#[derive(Default)]
pub struct Intake {
    gens: HashMap<GenId, Gen>,
    pub(crate) editing: BTreeSet<FileId>,
    abandoned: BTreeSet<FileId>,
}

const ABANDONED: usize = 4096;

impl Intake {
    pub fn lease(&mut self, g_id: GenId, job: JobId, grant: IdGrant) {
        let (files, streams) = (Files { low: grant.first(), above: BTreeSet::new() }, BTreeMap::new());
        let (fenced, asking, group, last, finals, used, in_round) = (false, false, vec![], None, None, 0, 0);
        self.gens.insert(
            g_id,
            Gen { job, fenced, grant, files, used, asking, streams, last, in_round, finals, group },
        );
    }

    pub fn accept(&mut self, p: impl Into<Pending>) -> Result<Answer, Refusal> {
        let p = p.into();
        let part = &p.part;
        let g = self.gens.get_mut(&part.generation).ok_or(Refusal::Unknown(part.generation))?;
        let (committed, received) = g.streams.get(&part.table).map_or((0, 0), |s| (s.committed, s.received));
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

    /// Fences the gen once, returning each stream's received frontier.
    pub fn fence(&mut self, g_id: GenId) -> Option<Vec<(TableId, u64)>> {
        let g = self.gens.get_mut(&g_id).filter(|g| !g.fenced)?;
        g.fenced = true;
        Some(g.streams.iter().map(|(t, s)| (*t, s.received)).collect())
    }

    pub(crate) fn abandon(&mut self, files: &BTreeSet<FileId>) -> Vec<GenId> {
        self.editing.retain(|f| !files.contains(f));
        self.abandoned.extend(files);
        while self.abandoned.len() > ABANDONED {
            self.abandoned.pop_first();
        }
        self.unread(files)
    }

    pub(crate) fn reads_abandoned(&self, part: &Part) -> bool {
        part.deps.iter().any(|d| self.abandoned.contains(d))
    }

    /// Drops pending parts depending on `lost` and later parts in their streams; returns cut gens.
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

    /// Records stream `(g_id, table)` committed up to `seq` with `files`.
    pub fn committed(&mut self, g_id: GenId, table: TableId, seq: u64, files: &[FileId]) -> Ack {
        let g = self.gens.get_mut(&g_id).expect("a committed stream's generation is open");
        let s = g.streams.entry(table).or_default();
        let seq = s.committed.max(seq);
        s.committed = seq;
        g.files.above.extend(files.iter().map(|f| f.0));
        g.used = files.iter().fold(g.used, |used, f| used.max(f.0));
        while let Some(low) = g.files.low.filter(|l| g.files.above.remove(l)) {
            g.files.low = g.grant.after(low);
        }
        let refill = !g.asking && g.grant.refill_due(FileId(g.used));
        g.asking |= refill;
        Ack { seq, refill }
    }

    pub fn refilled(&mut self, g_id: GenId, ids: Range<u64>) {
        let Some(g) = self.gens.get_mut(&g_id) else { return };
        (g.files.low, g.asking) = (g.files.low.or(Some(ids.start)), false);
        g.grant.push(ids);
    }

    pub(crate) fn unask(&mut self, g_id: GenId) {
        self.gens.get_mut(&g_id).into_iter().for_each(|g| g.asking = false);
    }

    pub fn grant(&self, g_id: GenId) -> Option<&IdGrant> {
        self.gens.get(&g_id).map(|g| &g.grant)
    }

    pub fn is_committed(&self, id: FileId) -> bool {
        let g = self.gens.values().find(|g| g.grant.holds(id));
        g.map_or(!self.editing.contains(&id), |g| {
            g.files.above.contains(&id.0) || g.files.low.is_none_or(|l| id.0 < l)
        })
    }

    pub(crate) fn deps(&self) -> Vec<(GenId, GenId, FileId)> {
        let mut out = vec![];
        for (c, g) in &self.gens {
            for f in g.streams.values().flat_map(|s| &s.pending).flat_map(|p| &p.part.deps) {
                let prod = self.gens.iter().find(|(p, pg)| *p != c && pg.grant.holds(*f));
                out.extend(prod.map(|(p, _)| (*c, *p, *f)));
            }
        }
        out
    }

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

    pub(crate) fn landed(&mut self, (g_id, table): StreamId, l: &fg_model::wire::Landed) {
        let parts = self.gens.get_mut(&g_id).and_then(|g| g.streams.get_mut(&table)).map(|s| &mut s.pending);
        if let Some(p) = parts.into_iter().flatten().find(|p| p.part.seq == l.seq) {
            p.part.pending.retain(|f| !l.files.contains(f));
        }
    }

    pub(crate) fn take(&mut self, (g_id, table): StreamId, n: usize) -> Vec<Pending> {
        let Some(g) = self.gens.get_mut(&g_id) else { return vec![] };
        let parts: Vec<_> =
            g.streams.get_mut(&table).map(|s| s.pending.drain(..n).collect()).unwrap_or_default();
        g.in_round += usize::from(!parts.is_empty());
        parts
    }

    pub(crate) fn drop_pending(&mut self, g_id: GenId) {
        self.gens
            .get_mut(&g_id)
            .into_iter()
            .flat_map(|g| g.streams.values_mut())
            .for_each(|s| s.pending.clear());
    }

    pub(crate) fn state(&self, g_id: GenId, table: TableId) -> Option<Committed> {
        let g = self.gens.get(&g_id)?;
        let (seq, low, above) =
            (g.streams.get(&table)?.committed, g.files.low, g.files.above.iter().copied().collect());
        Some(Committed { generation: g_id, table, seq, low, above })
    }

    pub(crate) fn settle(&mut self, (g_id, _): StreamId) {
        self.gens.get_mut(&g_id).into_iter().for_each(|g| g.in_round = g.in_round.saturating_sub(1));
    }

    pub(crate) fn untake(&mut self, (g_id, table): StreamId, parts: Vec<Pending>) {
        if let Some(s) = self.gens.get_mut(&g_id).and_then(|g| g.streams.get_mut(&table)) {
            s.pending.splice(0..0, parts);
        }
    }

    pub(crate) fn rewind(&mut self, (g_id, table): StreamId, from: u64) -> Vec<u64> {
        let Some(s) = self.gens.get_mut(&g_id).and_then(|g| g.streams.get_mut(&table)) else { return vec![] };
        let dropped = s.pending.iter().map(|p| p.part.seq).filter(|q| *q >= from).collect();
        s.pending.retain(|p| p.part.seq < from);
        (s.received, s.last) = (s.received.min(from - 1), s.last.filter(|l| *l < from));
        dropped
    }

    pub(crate) fn received(&self, g_id: GenId) -> BTreeMap<TableId, u64> {
        self.gens.get(&g_id).into_iter().flat_map(|g| &g.streams).map(|(t, s)| (*t, s.received)).collect()
    }

    pub(crate) fn holds(&self, (g_id, table): StreamId) -> bool {
        let Some(g) = self.gens.get(&g_id) else { return false };
        let open = |m: &Gen| !m.fenced && m.last.is_none() && !m.finals_in();
        let mut group = g.group.iter().filter_map(|m| self.gens.get(m));
        g.streams.get(&table).is_some_and(|s| s.last.is_some()) && (!g.finals_in() || group.any(open))
    }

    pub(crate) fn group(&mut self, gens: &[GenId]) {
        gens.iter().for_each(|g| self.gens.get_mut(g).into_iter().for_each(|x| x.group = gens.to_vec()));
    }

    pub fn end(&mut self, g_id: GenId, last: BTreeMap<TableId, u64>) {
        if let Some(g) = self.gens.get_mut(&g_id) {
            g.last = Some(last);
        }
    }

    pub fn drained(&mut self) -> Vec<(GenId, JobId, Vec<TableId>)> {
        let done = |g: &Gen| {
            let committed = |(t, seq): (&TableId, &u64)| g.streams.get(t).map_or(0, |s| s.committed) >= *seq;
            g.in_round == 0 && g.last.as_ref().is_some_and(|last| last.iter().all(committed))
        };
        let ids: Vec<_> = self.gens.iter().filter(|(_, g)| done(g)).map(|(id, _)| *id).collect();
        ids.into_iter()
            .map(|id| {
                let g = self.gens.remove(&id).expect("listed");
                (id, g.job, g.streams.into_keys().collect())
            })
            .collect()
    }

    pub fn ends(&self, job: JobId, kept: &BTreeMap<StreamId, u64>) -> Option<usize> {
        let mut n = 0;
        for (id, g) in self.gens.iter().filter(|(_, g)| g.job == job) {
            let at = |t: &TableId| kept.get(&(*id, *t)).copied().max(g.streams.get(t).map(|s| s.committed));
            let taken = kept.keys().filter(|k| k.0 == *id).count();
            let finals = g.streams.iter().filter_map(|(t, s)| Some((*t, s.last?)));
            let last = g.last.clone().or_else(|| g.finals_in().then(|| finals.collect()))?;
            (g.in_round == taken && last.iter().all(|(t, seq)| at(t).unwrap_or(0) >= *seq)).then_some(())?;
            n += 1;
        }
        Some(n)
    }

    pub(crate) fn pending_bytes(&self, g_id: GenId) -> u64 {
        let streams = self.gens.get(&g_id).into_iter().flat_map(|g| g.streams.values());
        streams.flat_map(|s| &s.pending).map(|p| part_bytes(&p.part)).sum()
    }

    #[cfg(test)]
    pub(crate) fn files(&self, g_id: GenId) -> &Files {
        &self.gens[&g_id].files
    }
}

pub(crate) fn part_bytes(p: &Part) -> u64 {
    p.cells.iter().map(|c| c.size).chain(p.files.iter().map(|f| f.size)).sum()
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Trigger {
    Interval,
    JobEnd,
    Now,
    OutboxFull,
}

pub fn trigger(part: &Part, pending: u64, window: u64) -> Option<Trigger> {
    match part.round {
        fg_model::wire::Round::Now => Some(Trigger::Now),
        fg_model::wire::Round::Interval if pending >= window => Some(Trigger::OutboxFull),
        fg_model::wire::Round::Interval => None,
    }
}

pub fn due(
    asked: Option<Trigger>,
    since_last: std::time::Duration,
    interval: std::time::Duration,
) -> Option<Trigger> {
    asked.or((since_last >= interval).then_some(Trigger::Interval))
}

pub(crate) fn kept(s: &crate::Shared, taken: &Taken) -> Vec<Vec<fg_model::formats::Loc>> {
    let fleet = s.fleet.lock().unwrap();
    let kept = |c: &fg_model::lease::ChainStart| {
        c.links.iter().take(c.from as usize).flat_map(|l| l.rows.clone()).collect::<Vec<_>>()
    };
    let lease = |g| fleet.leases.get(g).map(|h| h.lease.state.chains.iter().flat_map(kept).collect());
    taken.iter().map(|(id, _)| lease(&id.0).unwrap_or_default()).collect()
}

#[cfg(test)]
#[path = "tests/intake.rs"]
pub(crate) mod tests;
