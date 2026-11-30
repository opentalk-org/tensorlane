//! What a Range call reads again. A restart replays the rows of the open link: held in memory up
//! to `HOLD` bytes, past that read again from the store (`Host::rescan`) after the last link's
//! positions, where rows that reached the lease past its version are missing, so losing any
//! fails loudly. Each later pass (`iter()`) over an input is its rows at the lease version from
//! the store, sent by a task while the driver reads replies. It opens only after the input
//! ended; pass 0 then counts as read, and later passes are not hashed again. A restart inside
//! pass n resumes it after the rows read at the last link.

use super::{HOLD, Range};
use crate::chain::{Event, Sink};
use crate::range::Reply;
use arrow_array::RecordBatch;
use arrow_schema::Schema;
use fg_model::ids::Pos;
use fg_model::wire::{Input, Mark, Msg};
use fg_model::{Error, Result};
use futures::stream::{BoxStream, StreamExt};
use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio::task::AbortHandle;

impl Range {
    /// The rows of `batch` after the last position fed from `input`: rows of closed links, or
    /// after a replay from the store rows it already sent, are dropped; others fail loudly, as
    /// an ordered input comes in `_pos` order.
    pub(super) fn unseen(&mut self, input: u32, batch: &RecordBatch) -> Result<RecordBatch> {
        let pos = crate::chain::positions(batch)?;
        let below = |at: Option<&Pos>| at.map_or(0, |s| pos.iter().take_while(|p| *p <= s).count());
        let skip = below(self.seen.get(&input));
        if skip > below(self.chain.after().get(&input)) && !self.replayed.contains(&input) {
            let table = &self.spec.streams[input as usize].table;
            return Err(Error::Invalid(format!("rows of {table} reached the chain out of _pos order")));
        }
        if let Some(last) = pos.last().filter(|_| skip < pos.len()) {
            self.seen.insert(input, last.clone());
        }
        Ok(batch.slice(skip, batch.num_rows() - skip))
    }

    /// Drops the open link and starts the call again from the last state, replaying its rows.
    pub(crate) async fn restart(&mut self, sink: &mut dyn Sink) -> Result<()> {
        self.restarts += 1;
        let open = self.chain.reopen();
        self.void(open, sink);
        (self.run, self.cutoff) = (None, None);
        let held = self.held.replace((VecDeque::new(), 0));
        let fed = std::mem::replace(&mut self.seen, self.chain.after().clone());
        self.start().await?;
        let Some((held, _)) = held else { return self.replay(fed, sink).await };
        let mut ends = self.ended.clone();
        ends.retain(|i| self.mark.get(i).is_none_or(|m| m.0 == 0));
        for ev in held {
            if let Event::End { input } = ev {
                ends.remove(&input);
            }
            Box::pin(self.feed(ev, sink)).await?;
        }
        // Inputs that ended in a closed link end again for the new call; a pass ≥ 1 reopens from
        // the store with its own end.
        for input in ends {
            Box::pin(self.feed(Event::End { input }, sink)).await?;
        }
        Ok(())
    }

    /// Feeds each input's rows after the last link again from the store. Rows fed past the lease
    /// version (`fed`) are not there: losing any fails the lease.
    async fn replay(&mut self, fed: BTreeMap<u32, Pos>, sink: &mut dyn Sink) -> Result<()> {
        for (i, s) in self.spec.streams.clone().into_iter().enumerate() {
            let i = i as u32;
            self.replayed.insert(i);
            let mut rows = match self.mark.get(&i) {
                Some((pass, _)) if *pass > 0 => continue,
                _ => self.host.rescan(s.id),
            };
            while let Some(msg) = rows.next().await {
                let ev = match msg? {
                    Msg::Rows { batch, file } => Event::Rows { input: i, batch, file },
                    Msg::Mark(Mark::End) if self.ended.contains(&i) => Event::End { input: i },
                    _ => continue,
                };
                Box::pin(self.feed(ev, sink)).await?;
            }
            if fed.get(&i) > self.seen.get(&i) {
                return Err(Error::Failed(format!(
                    "a restart past {} MiB lost live rows of {}",
                    HOLD >> 20,
                    s.table
                )));
            }
        }
        Ok(())
    }

    /// The worker opened a pass over input `i`: pass 0 reads the feed; a later one, or the pass a
    /// restart resumes, is read again from the store, and the pass before it counts as read.
    pub(super) fn pass(&mut self, i: u32) -> Result<()> {
        let run = self.run.as_mut().expect("a running call");
        let (n, skip) = match (run.passes.get(&i), self.mark.get(&i)) {
            (Some(&n), _) if self.ended.contains(&i) => (n + 1, 0),
            (Some(_), _) => {
                return Err(Error::Invalid(format!("a second pass over input {i} before it ended")));
            }
            (None, Some(&(n, read))) if n > 0 => (n, read),
            (None, _) => (0, 0),
        };
        if run.passes.insert(i, n).is_none() && n == 0 {
            return Ok(());
        }
        let mut read = run.read.clone();
        read.iter_mut().skip(i as usize).take(1).for_each(|r| *r = u64::MAX);
        run.sent = self.chain.consume(std::mem::take(&mut run.sent), &mut run.taken, &read)?;
        let s = &self.spec.streams[i as usize];
        let at = (s.param.clone(), n, skip);
        run.tasks.push(forward(self.host.rescan(s.id), run.call.clone(), run.weak.clone(), at));
        Ok(())
    }

    /// Hashes the sent rows the worker consumed (`chain::Chain::consume`); without a report (the
    /// call's end) the last one holds.
    pub(super) fn consume(&mut self, read: Option<Vec<u64>>) -> Result<()> {
        let Some(run) = &mut self.run else { return Ok(()) };
        run.read = read.unwrap_or(std::mem::take(&mut run.read));
        run.sent = self.chain.consume(std::mem::take(&mut run.sent), &mut run.taken, &run.read)?;
        Ok(())
    }
}

pub(super) fn size(ev: &Event) -> usize {
    if let Event::Rows { batch, .. } = ev { batch.get_array_memory_size() } else { 0 }
}

/// Sends pass `pass` of `param` on `call` from `rows` (`Host::rescan`), after its first `skip`
/// rows; a read error goes to the call's replies. A task, so the driver keeps reading replies
/// while the worker reads the pass.
fn forward(
    mut rows: BoxStream<'static, Result<Msg>>,
    call: Arc<dyn Reply>,
    replies: mpsc::WeakSender<Result<Option<Msg>>>,
    (param, pass, skip): (String, u32, u64),
) -> AbortHandle {
    let task = async move {
        let mut skip = skip as usize;
        while let Some(msg) = rows.next().await {
            let (end, body) = match msg {
                Ok(Msg::Rows { batch, .. }) => {
                    let n = skip.min(batch.num_rows());
                    skip -= n;
                    (false, batch.slice(n, batch.num_rows() - n))
                }
                Ok(Msg::Mark(Mark::End)) => (true, RecordBatch::new_empty(Arc::new(Schema::empty()))),
                Ok(_) => continue,
                Err(e) => {
                    if let Some(tx) = replies.upgrade() {
                        drop(tx.send(Err(e)).await);
                    }
                    return;
                }
            };
            let input = Input { param: param.clone(), pass, end, body };
            if (end || input.body.num_rows() > 0) && call.send(Msg::Input(input)).await.is_err() {
                return;
            }
        }
    };
    tokio::spawn(task).abort_handle()
}
