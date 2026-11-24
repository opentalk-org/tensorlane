//! Rows of a split job crossing machines (design §7): each partition lease pushes the rows
//! of its per-row part to the home node as they leave its table stage, and the home node
//! merges the leases' streams in table order for its own steps. Commits happen behind,
//! on the lease's node; nobody waits for them but the end of the job.
//!
//! A lease whose node dies or is handed off runs again under a newer generation, from the
//! start of its range. The home node then drops the older generation's rows, and of the
//! newer one's the rows at or before the last position it passed on from that range: no row
//! twice, none missing. A lease's rows that do not come in table order fail the merge.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use arrow::array::{Array, ArrayRef, AsArray, RecordBatch, new_null_array};
use arrow::datatypes::{Field, Schema};
use fg_core::{Budget, Error, Result};
use futures::future::BoxFuture;
use tokio::sync::Notify;

use crate::execution::edge::{EdgeKind, Msg, Receiver, Sender, edge};
use crate::execution::stages::table::{Reader, send};

/// Where a partition lease of a split job sends its rows: the home node.
pub trait Outlet: Send + Sync {
    /// Rows of `table` in table order; `None` once the lease ended and its rows are
    /// committed.
    fn push(&self, table: &str, msg: Option<Msg>) -> BoxFuture<'_, Result<()>>;
}

/// The home node's side: rows of every partition lease, per table and range.
pub struct Inbox {
    memory: Budget,
    ranges: Mutex<HashMap<(String, u32), RangeIn>>,
    wake: Notify,
}

#[derive(Default)]
struct RangeIn {
    /// The newest generation that pushed rows for this range.
    generation: u64,
    tx: Option<Sender>,
    /// Its rows, until the merge takes them.
    rx: Option<Receiver>,
    /// That generation pushed its end.
    ended: bool,
}

impl Inbox {
    pub fn new(memory: &Budget) -> Inbox {
        Inbox {
            memory: memory.clone(),
            ranges: Mutex::default(),
            wake: Notify::new(),
        }
    }

    /// Rows (or the end) pushed by the lease of range `lo` under `generation`. A newer
    /// generation replaces the older one's stream; pushes of an older one are dropped.
    pub async fn deliver(
        &self,
        table: &str,
        lo: u32,
        generation: u64,
        msg: Option<Msg>,
    ) -> Result<()> {
        let tx = {
            let mut ranges = self.ranges.lock().unwrap();
            let r = ranges.entry((table.to_string(), lo)).or_default();
            if generation < r.generation || (generation == r.generation && r.ended) {
                return Ok(());
            }
            if generation > r.generation || r.tx.is_none() {
                let (tx, rx) = edge(EdgeKind::Stored, &self.memory);
                *r = RangeIn {
                    generation,
                    tx: Some(tx),
                    rx: Some(rx),
                    ended: false,
                };
            }
            match msg {
                Some(_) => r.tx.clone(),
                None => {
                    r.ended = true;
                    r.tx = None;
                    None
                }
            }
        };
        self.wake.notify_waiters();
        if let (Some(tx), Some(m)) = (tx, msg) {
            tx.send(m).await?;
        }
        Ok(())
    }

    /// The stream of range `lo` newer than `after`, once one is there.
    async fn next_stream(&self, table: &str, lo: u32, after: Option<u64>) -> (u64, Receiver) {
        loop {
            let woken = self.wake.notified();
            {
                let mut ranges = self.ranges.lock().unwrap();
                if let Some(r) = ranges.get_mut(&(table.to_string(), lo))
                    && after.is_none_or(|g| r.generation > g)
                    && let Some(rx) = r.rx.take()
                {
                    return (r.generation, rx);
                }
            }
            woken.await;
        }
    }

    /// Whether `generation` is still range `lo`'s newest, and whether it ended.
    fn state(&self, table: &str, lo: u32, generation: u64) -> (bool, bool) {
        let ranges = self.ranges.lock().unwrap();
        match ranges.get(&(table.to_string(), lo)) {
            Some(r) => (
                r.generation == generation,
                r.generation == generation && r.ended,
            ),
            None => (false, false),
        }
    }
}

/// A row stream sorted by `_pos`, from one partition lease.
struct Stream {
    lo: u32,
    generation: Option<u64>,
    rx: Option<Receiver>,
    head: Option<Head>,
    ended: bool,
    /// The last of its rows passed on, by any generation: a resent row at or before it
    /// already went.
    sent: Option<Vec<u64>>,
    /// The last row its generation pushed.
    last: Option<Vec<u64>>,
}

struct Head {
    msg: Msg,
    pos: Vec<Vec<u64>>,
    at: usize,
}

impl Head {
    fn pos(&self) -> &[u64] {
        &self.pos[self.at]
    }
}

/// The home node's stage for a table whose rows the partition leases compute: their
/// streams merged by `_pos`, delivered to the table's readers as the table stage would.
pub(crate) async fn merge(
    inbox: Arc<Inbox>,
    table: String,
    ranges: Vec<u32>,
    batch_rows: usize,
    outs: Vec<Reader>,
) -> Result<()> {
    let readers: Vec<&Reader> = outs.iter().collect();
    let mut streams: Vec<Stream> = ranges
        .into_iter()
        .map(|lo| Stream {
            lo,
            generation: None,
            rx: None,
            head: None,
            ended: false,
            sent: None,
            last: None,
        })
        .collect();
    // The last position passed on: every row still to come is after it.
    let mut passed: Option<Vec<u64>> = None;
    loop {
        // Rows held from a generation a newer one replaced are fenced off.
        for s in streams.iter_mut().filter(|s| s.head.is_some()) {
            if !inbox.state(&table, s.lo, s.generation.unwrap_or(0)).0 {
                s.head = None;
                s.rx = None;
            }
        }
        for s in streams.iter_mut().filter(|s| !s.ended && s.head.is_none()) {
            fill(&inbox, &table, s, passed.as_deref()).await?;
        }
        if streams.iter().all(|s| s.ended) {
            return Ok(());
        }
        // Take rows in position order while every open stream has a head.
        let mut picks: Vec<(usize, usize)> = Vec::new();
        let mut last_picks: Vec<Option<usize>> = vec![None; streams.len()];
        let mut fresh = None;
        while let Some(i) = (0..streams.len())
            .filter(|i| streams[*i].head.is_some())
            .min_by(|a, b| {
                let pa = streams[*a].head.as_ref().unwrap().pos();
                let pb = streams[*b].head.as_ref().unwrap().pos();
                pa.cmp(pb)
            })
        {
            let h = streams[i].head.as_mut().unwrap();
            let f = h.msg.kind.is_fresh();
            if fresh.is_some_and(|x| x != f) || picks.len() >= batch_rows {
                break;
            }
            fresh = Some(f);
            picks.push((i, h.at));
            last_picks[i] = Some(h.at);
            h.at += 1;
            if h.at == h.pos.len() {
                break;
            }
        }
        for (s, row) in streams.iter_mut().zip(last_picks) {
            if let Some(row) = row {
                s.sent = Some(s.head.as_ref().unwrap().pos[row].clone());
            }
        }
        if let Some(&(i, _)) = picks.last() {
            passed.clone_from(&streams[i].sent);
        }
        if !picks.is_empty() {
            let batch = interleave(&streams, &picks)?;
            send(&readers, &Msg::rows(batch, fresh.unwrap_or(true))).await?;
        }
        for s in &mut streams {
            if s.head.as_ref().is_some_and(|h| h.at == h.pos.len()) {
                s.head = None;
            }
        }
    }
}

/// The next batch of a stream's rows it did not pass on yet, or its end. A newer generation
/// of its lease replaces the stream it reads. Rows out of table order fail: a row before
/// `passed` that the merge did not pass on would be lost.
async fn fill(inbox: &Inbox, table: &str, s: &mut Stream, passed: Option<&[u64]>) -> Result<()> {
    loop {
        let Some(rx) = s.rx.as_mut() else {
            let (g, rx) = inbox.next_stream(table, s.lo, s.generation).await;
            s.generation = Some(g);
            s.rx = Some(rx);
            s.last = None;
            continue;
        };
        let generation = s.generation.unwrap_or(0);
        match rx.recv().await? {
            Some(msg) => {
                if !inbox.state(table, s.lo, generation).0 {
                    continue;
                }
                let pos = positions(&msg.batch)?;
                let ordered = s.last.iter().chain(&pos).is_sorted_by(|a, b| a < b);
                let at = pos.partition_point(|p| s.sent.as_ref().is_some_and(|q| p <= q));
                if !ordered
                    || pos
                        .get(at)
                        .zip(passed)
                        .is_some_and(|(p, q)| p.as_slice() <= q)
                {
                    return Err(Error::Storage(format!(
                        "{table}: rows of the partition lease at {} are out of table order",
                        s.lo
                    )));
                }
                s.last = pos.last().cloned().or(s.last.take());
                if at < pos.len() {
                    s.head = Some(Head { msg, pos, at });
                    return Ok(());
                }
            }
            None => {
                let (newest, ended) = inbox.state(table, s.lo, generation);
                if newest && ended {
                    s.ended = true;
                    return Ok(());
                }
                s.rx = None;
            }
        }
    }
}

/// One batch of the picked rows (stream, row of its head), in pick order. Heads of other
/// leases may lack a column one has (the marks of failed cells): those are null there.
fn interleave(streams: &[Stream], picks: &[(usize, usize)]) -> Result<RecordBatch> {
    let mut used: Vec<usize> = picks.iter().map(|(i, _)| *i).collect();
    used.sort_unstable();
    used.dedup();
    let batches: Vec<&RecordBatch> = used
        .iter()
        .map(|i| &streams[*i].head.as_ref().unwrap().msg.batch)
        .collect();
    let mut fields: Vec<Field> = Vec::new();
    for b in &batches {
        for f in b.schema().fields() {
            if !fields.iter().any(|x| x.name() == f.name()) {
                fields.push(f.as_ref().clone().with_nullable(true));
            }
        }
    }
    let schema = Arc::new(Schema::new(fields));
    let padded: Vec<RecordBatch> = batches
        .iter()
        .map(|b| {
            let columns: Vec<ArrayRef> = schema
                .fields()
                .iter()
                .map(|f| match b.column_by_name(f.name()) {
                    Some(c) if c.data_type() == f.data_type() => Ok(c.clone()),
                    Some(c) if c.data_type().is_null() => {
                        Ok(new_null_array(f.data_type(), c.len()))
                    }
                    Some(c) => arrow::compute::cast(c, f.data_type()).map_err(Error::storage),
                    None => Ok(new_null_array(f.data_type(), b.num_rows())),
                })
                .collect::<Result<_>>()?;
            RecordBatch::try_new(schema.clone(), columns).map_err(Error::storage)
        })
        .collect::<Result<_>>()?;
    let refs: Vec<&RecordBatch> = padded.iter().collect();
    let indices: Vec<(usize, usize)> = picks
        .iter()
        .map(|(i, row)| (used.binary_search(i).unwrap(), *row))
        .collect();
    arrow::compute::interleave_record_batch(&refs, &indices).map_err(Error::storage)
}

pub(crate) fn positions(b: &RecordBatch) -> Result<Vec<Vec<u64>>> {
    let c = b
        .column_by_name("_pos")
        .ok_or_else(|| Error::Storage("a batch of table rows has no _pos".into()))?;
    let l = c.as_list::<i32>();
    Ok((0..l.len())
        .map(|i| fg_store::tables::pos_values(l.value(i).as_ref()))
        .collect())
}

/// A partition lease's side: forward a table stage's rows to the home node, in order.
pub(crate) async fn push(outlet: Arc<dyn Outlet>, table: String, mut rx: Receiver) -> Result<()> {
    while let Some(m) = rx.recv().await? {
        outlet.push(&table, Some(m)).await?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use arrow::array::UInt64Array;
    use arrow::datatypes::UInt64Type;

    use super::*;
    use crate::execution::stages::table::Reads;

    fn rows(pos: &[u64]) -> Msg {
        let p = fg_store::tables::pos_array(pos.iter().map(|x| vec![*x]));
        let x = UInt64Array::from(pos.to_vec());
        Msg::rows(
            RecordBatch::try_from_iter([("_pos", p), ("x", Arc::new(x) as ArrayRef)]).unwrap(),
            true,
        )
    }

    #[tokio::test]
    async fn leases_merge_in_order_and_a_rerun_lease_adds_no_row_twice() {
        let budget = Budget::new(1 << 30);
        let inbox = Arc::new(Inbox::new(&budget));
        let (tx, mut rx) = edge(EdgeKind::Stored, &budget);
        let outs = vec![Reader {
            out: tx.into_ordered(),
            reads: Reads::Rows,
            node: "reader".into(),
            children: Vec::new(),
            sole: true,
            only: None,
        }];
        let merged = tokio::spawn(merge(inbox.clone(), "t".into(), vec![0, 512], 100, outs));
        inbox.deliver("t", 0, 1, Some(rows(&[0, 3]))).await.unwrap();
        inbox
            .deliver("t", 512, 2, Some(rows(&[1, 2, 4])))
            .await
            .unwrap();
        // Range 0's node is lost: generation 3 runs it again from the start, and a late
        // push of generation 1 is fenced off.
        inbox
            .deliver("t", 0, 3, Some(rows(&[0, 3, 5])))
            .await
            .unwrap();
        inbox.deliver("t", 0, 1, Some(rows(&[7]))).await.unwrap();
        inbox.deliver("t", 0, 3, Some(rows(&[6]))).await.unwrap();
        inbox.deliver("t", 0, 3, None).await.unwrap();
        inbox.deliver("t", 512, 2, Some(rows(&[8]))).await.unwrap();
        inbox.deliver("t", 512, 2, None).await.unwrap();
        merged.await.unwrap().unwrap();
        drop(inbox);
        let mut got = Vec::new();
        while let Some(m) = rx.recv().await.unwrap() {
            let x = m
                .batch
                .column_by_name("x")
                .unwrap()
                .as_primitive::<UInt64Type>()
                .clone();
            got.extend(x.values().iter().copied());
        }
        assert_eq!(got, vec![0, 1, 2, 3, 4, 5, 6, 8]);
    }

    #[tokio::test]
    async fn rows_of_a_lease_out_of_table_order_fail_the_merge() {
        let budget = Budget::new(1 << 30);
        let inbox = Arc::new(Inbox::new(&budget));
        let (tx, _rx) = edge(EdgeKind::Stored, &budget);
        let outs = vec![Reader {
            out: tx.into_ordered(),
            reads: Reads::Rows,
            node: "reader".into(),
            children: Vec::new(),
            sole: true,
            only: None,
        }];
        let merged = tokio::spawn(merge(inbox.clone(), "t".into(), vec![0, 512], 100, outs));
        // Range 0 scans a fragment of later rows first (a compaction moved it).
        inbox.deliver("t", 0, 1, Some(rows(&[10]))).await.unwrap();
        inbox
            .deliver("t", 512, 2, Some(rows(&[1, 20])))
            .await
            .unwrap();
        inbox.deliver("t", 0, 1, Some(rows(&[5]))).await.unwrap();
        inbox.deliver("t", 0, 1, None).await.unwrap();
        inbox.deliver("t", 512, 2, None).await.unwrap();
        let r = merged.await.unwrap();
        assert!(
            r.as_ref()
                .is_err_and(|e| e.to_string().contains("out of table order")),
            "{r:?}"
        );
    }
}
