//! Live-edge spooling (bounded memory + spill) and multi-writer `_pos` merge.

use super::merge::Head;
use fg_model::ids::{GenId, Pos, TableId};
use fg_model::wire::{Mark, Msg, Outcome};
use fg_model::{Error, Result};
use futures::future::{OptionFuture, join_all};
use lance::deps::datafusion;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs::File;
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use tokio::sync::mpsc;

pub(crate) type Tagged = (GenId, Option<TableId>, Msg, Option<fg_link::Owed>);

struct Fifo {
    mem: VecDeque<(GenId, Msg, usize, Option<fg_link::Owed>)>,
    bytes: usize,
    budget: usize,
    path: PathBuf,
    file: Option<File>,
    spilled: usize,
    at: (u64, u64),
    hold: bool,
}

impl Fifo {
    fn is_empty(&self) -> bool {
        self.mem.is_empty() && self.spilled == 0
    }

    fn push(&mut self, (w, msg, owed): (GenId, Msg, Option<fg_link::Owed>)) -> Result<()> {
        let size = msg.batch().map_or(64, |b| b.get_array_memory_size());
        if self.hold || self.spilled == 0 && self.bytes + size <= self.budget.max(size) {
            self.bytes += size;
            self.mem.push_back((w, msg, size, owed.filter(|_| self.hold)));
            return Ok(());
        }
        self.write(w, &msg.encode()?).map_err(|e| io(&self.path, &e))
    }

    fn write(&mut self, w: GenId, data: &[u8]) -> std::io::Result<()> {
        let file = match &mut self.file {
            Some(f) => f,
            None => self
                .file
                .insert(File::options().create(true).truncate(true).read(true).write(true).open(&self.path)?),
        };
        file.seek(SeekFrom::Start(self.at.1))?;
        file.write_all(&w.0.to_le_bytes())?;
        file.write_all(&(data.len() as u64).to_le_bytes())?;
        file.write_all(data)?;
        self.at.1 += 16 + data.len() as u64;
        self.spilled += 1;
        Ok(())
    }

    fn pop(&mut self) -> Result<(GenId, Msg)> {
        if let Some((w, msg, size, _owed)) = self.mem.pop_front() {
            return (self.bytes -= size, Ok((w, msg))).1;
        }
        let (w, data) = self.read().map_err(|e| io(&self.path, &e))?;
        Ok((w, Msg::decode(datafusion::arrow::buffer::Buffer::from_vec(data))?))
    }

    fn read(&mut self) -> std::io::Result<(GenId, Vec<u8>)> {
        let file = self.file.as_mut().ok_or(std::io::ErrorKind::NotFound)?;
        let mut head = [0u8; 16];
        file.seek(SeekFrom::Start(self.at.0))?;
        file.read_exact(&mut head)?;
        let (w, len) = (
            u64::from_le_bytes(head[..8].try_into().unwrap()),
            u64::from_le_bytes(head[8..].try_into().unwrap()),
        );
        let mut data = vec![0; len as usize];
        file.read_exact(&mut data)?;
        self.at.0 += 16 + len;
        self.spilled -= 1;
        if self.spilled == 0 {
            file.set_len(0)?;
            self.at = (0, 0);
        }
        Ok((GenId(w), data))
    }
}

fn io(path: &Path, e: &std::io::Error) -> Error {
    Error::Failed(format!("live spill {}: {e}", path.display()))
}

pub(super) fn lone((i, l): &(&super::Input, &fg_model::lease::LiveInput)) -> (TableId, bool) {
    (i.table, i.ordered && l.ordered && l.producers.len() <= 1)
}

pub(crate) fn spool(
    mut rx: mpsc::Receiver<Tagged>,
    tables: &[(TableId, bool)],
    dir: &Path,
    budget: usize,
) -> BTreeMap<TableId, mpsc::Receiver<Result<(GenId, Msg)>>> {
    let (mut ins, mut outs) = (BTreeMap::new(), BTreeMap::new());
    for &(t, hold) in tables {
        let ((tx, input), (out, rx)) = (mpsc::channel(1), mpsc::channel(1));
        let (mem, file, path) = (VecDeque::new(), None, dir.join(format!("live-{}.spill", t.0)));
        let q = Fifo {
            mem,
            bytes: 0,
            budget,
            path,
            file,
            spilled: 0,
            at: (0, 0),
            hold: hold && tables.len() == 1,
        };
        tokio::spawn(queue(input, out, q));
        ins.insert(t, tx);
        outs.insert(t, rx);
    }
    tokio::spawn(async move {
        while let Some((w, t, msg, owed)) = rx.recv().await {
            match t {
                Some(t) => drop(OptionFuture::from(ins.get(&t).map(|tx| tx.send((w, msg, owed)))).await),
                None => drop(join_all(ins.values().map(|tx| tx.send((w, msg.clone(), None)))).await),
            }
        }
    });
    outs
}

async fn queue(
    mut input: mpsc::Receiver<(GenId, Msg, Option<fg_link::Owed>)>,
    out: mpsc::Sender<Result<(GenId, Msg)>>,
    mut q: Fifo,
) {
    let mut open = true;
    while open || !q.is_empty() {
        tokio::select! {
            m = input.recv(), if open => match m.map(|m| q.push(m)) {
                Some(Ok(())) => {}
                Some(Err(e)) => return drop(out.send(Err(e)).await),
                None => open = false,
            },
            permit = out.reserve(), if !q.is_empty() => {
                let Ok(permit) = permit else { return };
                let next = q.pop();
                let failed = next.is_err();
                permit.send(next);
                if failed { return; }
            }
        }
    }
    if let Some(f) = q.file.take() {
        drop((f, std::fs::remove_file(&q.path)));
    }
}

enum Frontier {
    Any,
    Above(Pos),
    Ended,
}

struct Writer {
    queue: VecDeque<Result<Head, Msg>>,
    frontier: Frontier,
    opened: bool,
}

impl Writer {
    const NEW: Writer = Writer { queue: VecDeque::new(), frontier: Frontier::Any, opened: false };

    fn head(&self) -> Option<&Pos> {
        self.queue.front()?.as_ref().ok().map(Head::next)
    }
}

pub(super) struct Writers {
    all: BTreeMap<GenId, Writer>,
    ordered: bool,
    marks: bool,
    pub(super) advanced: Option<Pos>,
    fenced: BTreeSet<GenId>,
}

impl Writers {
    pub(super) fn new(live: &super::live::Live) -> Writers {
        let all = live.writers.iter().map(|w| (*w, Writer::NEW)).collect();
        let (marks, advanced) = (live.marks && live.ordered, Some(Pos(vec![])));
        Writers { all, ordered: live.ordered, marks, advanced, fenced: BTreeSet::new() }
    }

    pub(super) fn take(
        &mut self,
        w: GenId,
        msg: Msg,
        columns: &Option<BTreeSet<String>>,
    ) -> Result<Vec<Msg>> {
        if let Msg::Ended(e) = &msg {
            let lost = self.all.get(&w).is_some_and(|x| !x.opened || matches!(e.outcome, Outcome::Failed(_)));
            return match lost {
                true => {
                    Err(Error::Gone(format!("the live edge of gen {} lost rows: relet from the store", w.0)))
                }
                false => Ok(vec![]),
            };
        }
        if matches!(msg, Msg::Fence(_)) {
            self.all.remove(&w);
            self.fenced.insert(w);
            return self.ready();
        }
        if self.fenced.contains(&w) {
            return Ok(vec![]);
        }
        let writer = self.all.entry(w).or_insert(Writer::NEW);
        writer.opened |= matches!(msg, Msg::Rows { .. } | Msg::Void(_) | Msg::Mark(_));
        match msg {
            Msg::Push(_) | Msg::Mark(Mark::Settled(_)) => {}
            Msg::Mark(Mark::End) => writer.frontier = Frontier::Ended,
            Msg::Mark(Mark::Advanced(p)) => match &writer.frontier {
                Frontier::Above(q) if *q >= p => {}
                Frontier::Ended => {}
                _ => writer.frontier = Frontier::Above(p),
            },
            Msg::Rows { batch, file } if !self.ordered => {
                return Ok(vec![Msg::Rows { batch: super::project(batch, columns)?, file }]);
            }
            Msg::Rows { batch, file } => {
                let pos = super::positions(&batch)?
                    .ok_or_else(|| Error::Invalid("an ordered live edge needs _pos".into()))?;
                let Some(last) = pos.last().cloned() else { return Ok(vec![]) };
                let batch = super::project(batch, columns)?;
                writer.queue.push_back(Ok(Head { file, batch, pos, at: 0 }));
                if !matches!(writer.frontier, Frontier::Ended) {
                    writer.frontier = Frontier::Above(last);
                }
            }
            other if !self.ordered => return Ok(vec![other]),
            other => writer.queue.push_back(Err(other)),
        }
        self.ready()
    }

    fn ready(&mut self) -> Result<Vec<Msg>> {
        let mut out = vec![];
        loop {
            for x in self.all.values_mut() {
                while let Some(Err(_)) = x.queue.front() {
                    out.extend(x.queue.pop_front().and_then(|v| v.err()));
                }
            }
            let heads = self.all.iter().filter_map(|(w, x)| Some((*w, x.head()?)));
            let Some((i, p)) = heads.min_by(|a, b| a.1.cmp(b.1)) else { break };
            let tied: Vec<GenId> = self.all.iter().filter(|x| x.1.head() == Some(p)).map(|x| *x.0).collect();
            let mut bound: Option<(&Pos, bool)> = None;
            for (_, x) in self.all.iter().filter(|(w, _)| !tied.contains(w)) {
                let b = match (x.head(), &x.frontier) {
                    (Some(h), _) => (h, false),
                    (None, Frontier::Above(p)) => (p, true),
                    (None, Frontier::Ended) => continue,
                    (None, Frontier::Any) => return Ok(self.advance(out)),
                };
                bound = Some(bound.map_or(b, |a| if b.0 < a.0 { b } else { a }));
            }
            let bound = bound.map(|(p, f)| (p.clone(), f));
            let below = |p: &Pos| bound.as_ref().is_none_or(|(b, frontier)| p < b || *frontier && p == b);
            let head = |w: &GenId| match self.all[w].queue.front() {
                Some(Ok(h)) => h,
                _ => unreachable!("a head"),
            };
            let first = head(&i);
            let same = |k: usize| {
                tied.iter().all(|w| head(w).pos.get(head(w).at + k) == first.pos.get(first.at + k))
            };
            let n = (0..first.pos.len() - first.at)
                .take_while(|&k| below(&first.pos[first.at + k]) && same(k))
                .count();
            if n == 0 {
                break;
            }
            let (file, mut parts) = (first.file, vec![]);
            for w in &tied {
                let Some(Ok(h)) = self.all.get_mut(w).expect("tied").queue.front_mut() else {
                    unreachable!()
                };
                parts.push(h.batch.slice(h.at, n));
                h.at += n;
                if h.at == h.pos.len() {
                    self.all.get_mut(w).expect("tied").queue.pop_front();
                }
            }
            out.push(Msg::Rows { batch: super::live::merged(parts)?, file });
        }
        Ok(self.advance(out))
    }

    fn advance(&mut self, mut out: Vec<Msg>) -> Vec<Msg> {
        if !self.marks || self.all.values().any(|x| !x.queue.is_empty()) {
            return out;
        }
        let mut low: Option<&Pos> = None;
        for x in self.all.values() {
            match &x.frontier {
                Frontier::Any => return out,
                Frontier::Above(p) => low = Some(low.map_or(p, |l| l.min(p))),
                Frontier::Ended => {}
            }
        }
        if let Some(low) = low.filter(|l| self.advanced.as_ref().is_none_or(|a| *l > a)).cloned() {
            self.advanced = Some(low.clone());
            out.push(Msg::Mark(Mark::Advanced(low)));
        }
        out
    }

    pub(super) fn passed(&self, p: &Pos) -> bool {
        !self.all.is_empty()
            && self.all.values().all(|x| {
                let sent = match &x.frontier {
                    Frontier::Any => false,
                    Frontier::Above(q) => q >= p,
                    Frontier::Ended => true,
                };
                sent && x.head().is_none_or(|h| h > p)
            })
    }

    pub(super) fn ended(&self) -> bool {
        let done = |x: &Writer| matches!(x.frontier, Frontier::Ended) && x.queue.is_empty();
        !self.all.is_empty() && self.all.values().all(done)
    }
}

pub(crate) fn spawn_acks(
    acks: std::sync::Arc<fg_link::Stream>,
    ackd: std::sync::Arc<crate::upload::Outbox>,
) -> tokio::sync::mpsc::Receiver<fg_model::wire::Refused> {
    let (tx, rx) = tokio::sync::mpsc::channel(64);
    tokio::spawn(async move {
        while let Ok(Some(msg)) = acks.recv().await {
            match msg {
                fg_model::wire::Msg::Ack { seq, ids, siblings, .. } => {
                    ackd.ack(seq, ids);
                    ackd.siblings_acked(&siblings);
                }
                fg_model::wire::Msg::Refused(r) => {
                    if tx.send(r).await.is_err() {
                        break;
                    }
                }
                _ => break,
            }
        }
    });
    rx
}

#[cfg(test)]
#[path = "tests/inbox.rs"]
mod tests;
