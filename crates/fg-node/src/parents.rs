//! A 1→N op's parents: which run, and their calls.
//!
//! `Reuse` keeps what earlier runs expanded (core-model §5 "Children"). An input fragment whose
//! every parent was expanded under an accepted recipe (this op's, or one it keeps) is skipped, but
//! for `refresh=` parents; it is recorded by `coverage(input, fragment, <Rows name>)` with
//! `files_read = v<Lance version>` (`Part::expanded`). The children of parents deleted since are
//! voided first (`version_diff`), and a parent that runs again first voids the children committed
//! before it, found by one forward scan of the output.

use crate::batcher::{self, Failure, Fault, Policy};
use crate::cell::ADDR;
use crate::engine::Sink;
use crate::expand::{Out, Spec};
use crate::procs::Slots;
use crate::stamp::{self, Chunker, Head, mismatch, records};
use arrow_array::cast::AsArray;
use arrow_array::types::UInt64Type;
use arrow_array::{ArrayRef, RecordBatch, UInt64Array};
use fg_model::formats::Row;
use fg_model::ids::{FileId, Key, Pos, PosRange, RowAddr, TableId};
use fg_model::lease::Lease;
use fg_model::part::Expanded;
use fg_model::wire::{Msg, ParentRecord, ParentStatus};
use fg_model::{Error, Result};
use futures::StreamExt;
use futures::stream::BoxStream;
use lance::deps::datafusion::arrow::compute::concat_batches;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;
use tokio::sync::mpsc;

/// Which parents a refresh calls again.
enum Refresh {
    None,
    All,
    Ids(BTreeSet<String>),
}

/// What a 1→N lease reuses of earlier runs, and what it expanded whole.
pub(crate) struct Reuse {
    /// Input fragments expanded before: the Lance version then, and whether under an accepted recipe.
    covered: BTreeMap<FileId, (u64, bool)>,
    refresh: Refresh,
    /// The input's Lance version at the lease, and the recipe this lease expands under.
    version: Option<u64>,
    recipe: Key,
    seen: BTreeSet<FileId>,
    pub(crate) failed: bool,
    started: bool,
    /// Committed output rows this lease voided.
    pub(crate) gone: BTreeSet<u64>,
    stale: Option<Stale>,
}

impl Reuse {
    pub(crate) fn of(lease: &Lease, spec: &Spec) -> Reuse {
        let op = spec.op.op_key;
        let kept = lease.state.keeps.iter().filter(|k| k.0 == op).flat_map(|k| k.1.iter().copied());
        let recipe = |k: Key| fg_logic::keys::recipe_key(&k, &spec.constants);
        let accepted: BTreeSet<Key> = std::iter::once(op).chain(kept).map(recipe).collect();
        let mine =
            lease.state.coverage.iter().filter(|c| c.table_id == spec.over && c.column_name == spec.name);
        let at = |c: &fg_model::record::Coverage| c.files_read.strip_prefix('v').and_then(|v| v.parse().ok());
        let covered =
            mine.filter_map(|c| Some((c.fragment, (at(c)?, accepted.contains(&c.recipe))))).collect();
        let slice: BTreeSet<String> =
            lease.options.slice.iter().filter(|s| s.0 == op).flat_map(|s| s.1.iter().cloned()).collect();
        let refresh = match (slice.is_empty(), lease.options.refresh.contains(&op)) {
            (false, _) => Refresh::Ids(slice),
            (true, true) => Refresh::All,
            (true, false) => Refresh::None,
        };
        let version = lease.lance.iter().find(|l| l.0 == spec.over).map(|l| l.1);
        let (seen, gone, recipe) = (BTreeSet::new(), BTreeSet::new(), recipe(op));
        Reuse { covered, refresh, version, recipe, seen, failed: false, started: false, gone, stale: None }
    }

    /// Whether parent `id` of input fragment `file` keeps its children without a call.
    pub(crate) fn skip(&mut self, file: FileId, id: &str) -> bool {
        self.seen.insert(file);
        let again = match &self.refresh {
            Refresh::None => false,
            Refresh::All => true,
            Refresh::Ids(ids) => ids.contains(id),
        };
        !again && self.covered.get(&file).is_some_and(|c| c.1)
    }

    /// Once, at the first input: the child ranges of parents deleted since their fragment was
    /// expanded, under `rank`.
    pub(crate) async fn deleted(
        &mut self,
        sink: &Sink,
        over: TableId,
        rank: Option<i64>,
    ) -> Result<Vec<PosRange>> {
        let Some(now) = self.version.filter(|_| !std::mem::replace(&mut self.started, true)) else {
            return Ok(vec![]);
        };
        let olds: BTreeSet<u64> = self.covered.values().map(|c| c.0).filter(|v| *v < now).collect();
        let mut ranges = vec![];
        for old in olds {
            let diff = fg_store::tables::version_diff(&sink.store, over, old, now).await?;
            let then = |f: FileId| self.covered.get(&f).is_some_and(|c| c.0 == old);
            let gone = diff.deleted.into_iter().filter(|d| then(d.0.file()));
            ranges.extend(gone.map(|d| PosRange::children(under(rank, d.1))));
        }
        Ok(ranges)
    }

    /// Voids the children that `output` (the lease's table at its start) holds under `parent`,
    /// which runs again; returns whether there were any. Parents come in `_pos` order, so one
    /// forward scan serves the lease.
    pub(crate) async fn stale(
        &mut self,
        sink: &mut Sink,
        output: Option<(TableId, u64)>,
        parent: &Pos,
    ) -> Result<bool> {
        let Some((t, v)) = output else { return Ok(false) };
        let range = PosRange::children(parent.clone());
        if self.stale.is_none() {
            let rows =
                fg_store::tables::scan_after(&sink.store, t, v, Some(&range.lo), &[ADDR, "_pos"]).await?;
            self.stale = Some(Stale { rows, held: VecDeque::new() });
        }
        let stale = self.stale.as_mut().expect("opened");
        let mut gone: BTreeMap<FileId, Vec<u32>> = BTreeMap::new();
        loop {
            while let Some((a, q)) = stale.held.front() {
                if q >= &range.lo && !range.contains(q) {
                    break;
                }
                if range.contains(q) && self.gone.insert(*a) {
                    gone.entry(FileId(a >> 32)).or_default().push(*a as u32);
                }
                stale.held.pop_front();
            }
            if !stale.held.is_empty() {
                break;
            }
            let Some(batch) = stale.rows.next().await else { break };
            let batch = batch?;
            let bad = || Error::Invalid("a scan without _rowaddr or _pos".into());
            let (addrs, pos) =
                batch.column_by_name(ADDR).zip(batch.column_by_name("_pos")).ok_or_else(bad)?;
            let pos = Pos::from_arrow(pos.as_list::<i32>())?;
            stale.held.extend(addrs.as_primitive::<UInt64Type>().values().iter().copied().zip(pos));
        }
        let any = !gone.is_empty();
        gone.into_iter().for_each(|(f, offsets)| sink.void(f, offsets));
        Ok(any)
    }

    /// What the lease expanded whole, unless a parent failed.
    pub(crate) fn expanded(&self, spec: &Spec) -> Option<Expanded> {
        let (table, name, op_key, recipe) = (spec.over, spec.name.clone(), spec.op.op_key, self.recipe);
        let fragments = self.seen.iter().copied().collect();
        let version = self.version.filter(|_| !self.failed)?;
        Some(Expanded { table, version, name, op_key, recipe, fragments })
    }
}

/// `p` under `[rank]`, for a writer's rows.
pub(crate) fn under(rank: Option<i64>, p: Pos) -> Pos {
    rank.map_or(p.clone(), |k| Pos([&[k][..], &p.0].concat()))
}

/// A forward scan of the output's committed `(row address, _pos)`.
struct Stale {
    rows: BoxStream<'static, Result<RecordBatch>>,
    held: VecDeque<(u64, Pos)>,
}

/// A 1→N op's calls: its spec, workers and retry policy.
pub(crate) struct Parents {
    pub(crate) spec: Spec,
    pub(crate) slots: Slots<'static>,
    pub(crate) policy: Policy,
}

/// Calls one parent and hands its chunks to the driver, retrying per the policy.
pub(crate) async fn parent(
    parents: &Parents,
    row: RecordBatch,
    head: Head,
    tx: &mpsc::Sender<Out>,
) -> Result<()> {
    let spec = &parents.spec;
    let (id, pos, call) = (head.id, head.pos, head.call);
    let mut sent: Vec<Key> = vec![];
    let mut tried = 0;
    loop {
        tried += 1;
        let fault = match attempt(parents, &row, (&id, &pos, &call), &mut sent, tx).await? {
            None => return Ok(()),
            Some(fault) => fault,
        };
        let last = matches!(fault, Fault::Oom(_)) || tried >= parents.policy.retries;
        if last {
            let failure = Failure { fault, attempts: tried };
            let records = crate::records::records(
                &row,
                &spec.op.name,
                &spec.op.name,
                &[(0, call.to_string(), &failure)],
            )?;
            drop(tx.send(Out::Failed(records.expect("one failed row"))).await);
            return Ok(());
        }
        tokio::time::sleep(parents.policy.backoff.wait(tried - 1, Default::default()).unwrap_or_default())
            .await;
    }
}

/// One call of a parent: `None` once it is done, else why it failed.
async fn attempt(
    parents: &Parents,
    row: &RecordBatch,
    (id, pos, call): (&str, &Pos, &Key),
    sent: &mut Vec<Key>,
    tx: &mpsc::Sender<Out>,
) -> Result<Option<Fault>> {
    let spec = &parents.spec;
    let args = stamp::args(&spec.params, row, &[0])?;
    let c = stamp::call(&spec.op, *call, args);
    let stream = match parents.slots.call(c).await {
        Ok(s) => s,
        Err(e) => {
            return Ok(Some(match e {
                Error::Oom(m) => Fault::Oom(m),
                e => Fault::Lost(e.to_string()),
            }));
        }
    };
    let (mut chunker, mut i) = (Chunker::default(), 0u64);
    let flush = async |chunk: RecordBatch, i: &mut u64, sent: &mut Vec<Key>| -> Result<()> {
        let keyed = chunk.column_by_name(&spec.id_field).cloned();
        let mut columns = stamp::children((id, pos, call), *i, chunk.num_rows(), keyed.as_deref())?;
        let ids = fg_store::tables::id_keys(columns[0].1.as_ref())?;
        let first = *i as usize;
        let skip = match mismatch(sent, &ids, first) {
            Some(m) => {
                drop(tx.send(Out::Void(m as u64)).await);
                sent.truncate(m);
                m - first
            }
            _ => sent.len().saturating_sub(first).min(ids.len()),
        };
        *i += chunk.num_rows() as u64;
        if skip == ids.len() {
            return Ok(());
        }
        let chunk = chunk.slice(skip, chunk.num_rows() - skip);
        columns.iter_mut().for_each(|c| c.1 = c.1.slice(skip, chunk.num_rows()));
        columns
            .extend(chunk.schema().fields().iter().map(|f| f.name().clone()).zip(chunk.columns().to_vec()));
        sent.extend(&ids[skip..]);
        let rows = RecordBatch::try_from_iter(columns)?;
        drop(tx.send(Out::Chunk { first: (first + skip) as u64, rows }).await);
        Ok(())
    };
    let fault = loop {
        let got = match parents.policy.timeout {
            None => Ok(stream.recv().await),
            Some(t) => tokio::time::timeout(t, stream.recv()).await,
        };
        let body = match got {
            Err(_) => break batcher::timed_out(parents.policy.timeout.unwrap_or_default()),
            Ok(Err(Error::Oom(m))) => break Fault::Oom(m),
            Ok(Err(e)) => break Fault::Lost(e.to_string()),
            Ok(Ok(None)) => {
                if let Some(chunk) = chunker.take()? {
                    flush(chunk, &mut i, sent).await?;
                }
                if (i as usize) < sent.len() {
                    drop(tx.send(Out::Void(i)).await);
                    sent.truncate(i as usize);
                }
                drop(tx.send(Out::Done(i)).await);
                return Ok(None);
            }
            Ok(Ok(Some(Msg::Error { type_name, message, traceback }))) => {
                break batcher::raised(type_name, message, traceback);
            }
            Ok(Ok(Some(Msg::Yield(y)))) => y.body,
            Ok(Ok(Some(Msg::Batch(b)))) => b,
            Ok(Ok(Some(_))) => continue,
        };
        for chunk in chunker.push(records(body)?)? {
            flush(chunk, &mut i, sent).await?;
        }
    };
    Ok(Some(fault))
}

#[cfg(test)]
#[path = "tests/parents.rs"]
mod tests;

/// A chunk's place in the output: first child, fragment, offset in it, rows.
pub(crate) type Placed = (u64, FileId, u32, u32);

/// Chunks of consecutive parents that wait to share one fragment of at most `CHUNK_ROWS` rows or
/// `CHUNK_BYTES` bytes, so small parents do not cost a file each. A parent's `partial(c)` is
/// recorded once its chunk is written, and its `done(n)` waits for its last chunk here.
#[derive(Default)]
pub(crate) struct Fill {
    rows: Vec<RecordBatch>,
    size: (usize, usize),
    owners: Vec<(Pos, Key, Row, u64, u32)>,
    done: Vec<ParentRecord>,
}

impl Fill {
    /// Whether `rows` can join the chunks waiting: same columns, within the fragment's bounds.
    pub(crate) fn fits(&self, rows: &RecordBatch) -> bool {
        let (n, bytes) = (self.size.0 + rows.num_rows(), self.size.1 + rows.get_array_memory_size());
        let within = n <= stamp::CHUNK_ROWS && bytes <= stamp::CHUNK_BYTES;
        self.rows.first().is_none_or(|r| r.schema() == rows.schema() && within)
    }

    /// Adds `parent`'s chunk from child `first`; true once the waiting chunks fill a fragment.
    pub(crate) fn push(&mut self, parent: (Pos, Key, Row), first: u64, rows: RecordBatch) -> bool {
        self.owners.push((parent.0, parent.1, parent.2, first, rows.num_rows() as u32));
        self.size = (self.size.0 + rows.num_rows(), self.size.1 + rows.get_array_memory_size());
        self.rows.push(rows);
        self.size.0 >= stamp::CHUNK_ROWS || self.size.1 >= stamp::CHUNK_BYTES
    }

    /// A parent's `done(n)`: recorded now, or after its chunks waiting here are written.
    pub(crate) fn done(&mut self, r: ParentRecord, sink: &mut Sink) {
        match self.owners.iter().any(|o| o.1 == r.call_key) {
            true => self.done.push(r),
            false => sink.parent(r),
        }
    }

    /// Writes the waiting chunks as one fragment, in `_pos` order, and sends its rows downstream,
    /// then records each parent's `partial(c)` and the waiting `done(n)`s. Returns where each
    /// parent's chunk went.
    pub(crate) async fn flush(&mut self, sink: &mut Sink) -> Result<Vec<(Pos, Placed)>> {
        let Some(first) = self.rows.first() else { return Ok(vec![]) };
        let mut order: Vec<usize> = (0..self.owners.len()).collect();
        order.sort_by(|a, b| {
            (&self.owners[*a].0, self.owners[*a].3).cmp(&(&self.owners[*b].0, self.owners[*b].3))
        });
        let rows = concat_batches(&first.schema(), order.iter().map(|i| &self.rows[*i]))?;
        self.owners = order.into_iter().map(|i| self.owners[i].clone()).collect();
        let file = sink.rows(&rows).await?;
        let n = rows.num_rows() as u32;
        let addr = UInt64Array::from_iter_values((0..n).map(|o| u64::from(RowAddr::new(file, o))));
        let names = rows.schema().fields().iter().map(|f| f.name().clone()).collect::<Vec<_>>();
        let columns = names.into_iter().zip(rows.columns().to_vec());
        let columns = std::iter::once((ADDR.to_owned(), Arc::new(addr) as ArrayRef)).chain(columns);
        sink.downstream(Msg::Rows { batch: RecordBatch::try_from_iter(columns)?, file }).await;
        let (mut placed, mut off) = (vec![], 0);
        for (pos, call_key, parent, first, n) in std::mem::take(&mut self.owners) {
            sink.parent(ParentRecord { call_key, parent, status: ParentStatus::Partial(first + n as u64) });
            placed.push((pos, (first, file, off, n)));
            off += n;
        }
        std::mem::take(&mut self.done).into_iter().for_each(|r| sink.parent(r));
        (self.rows, self.size) = (vec![], (0, 0));
        Ok(placed)
    }
}
