//! Re-execute an opaque call in the same lease. Retain the immutable input
//! pages through prefetch, but track consumption and EOF independently.
use super::{CONTROL, CheckedOutput, Duration, Output, Peer, Session, Stage, Turn, ipc, read};
use crate::process::actor::Journal;
use arrow_array::RecordBatch;
use std::io::Write;
use tl_core::{Map, Result, runtime};
use tl_exec::{Action, Attempts, InputEvent, Machine, Task};
use tl_net::Sealed;
use tokio::net::UnixStream;
use tokio::time::sleep;

/// The input pages of a call that stay open as shared files. A live producer
/// sends many small pages, so copy the ones after these.
const FILES: usize = 64;

enum Page {
    Shared(Sealed),
    Copied(bytes::Bytes),
}

impl Page {
    async fn send(&self, socket: &UnixStream) -> Result<()> {
        match self {
            Self::Shared(file) => file.send(socket).await,
            Self::Copied(bytes) => {
                let file = Sealed::create(|mut file| file.write_all(bytes).map_err(runtime))?;
                file.send(socket).await
            }
        }
        .map_err(runtime)
    }
}

#[derive(Default)]
pub(super) struct Cursor {
    pages: Vec<(Page, usize, bool)>,
    next: usize,
    delivered: usize,
    eof: bool,
    consumed: usize,
    closed: bool,
    /// The furthest position that any earlier attempt reported.
    reached: (usize, bool),
}

#[derive(Default)]
pub(in crate::process) struct Replay {
    pub(super) slots: Map<String, Cursor>,
    pub(super) reported: bool,
    pub(super) enabled: bool,
    pub(super) retained: usize,
    /// How many input pages are open files.
    files: usize,
    positional: bool,
    streams: Map<String, Prefix>,
}

#[derive(Default)]
struct Prefix {
    output: Vec<RecordBatch>,
    index: usize,
    offset: usize,
}

impl Replay {
    pub(in crate::process) fn new(
        cursors: &tl_exec::Cursors,
        batch: &mut RecordBatch,
        enabled: bool,
        positional: bool,
    ) -> Self {
        let slots = cursors.slots().map(|name| (name.clone(), Cursor::default())).collect();
        if cursors.slots().len() > 0 {
            batch.schema_metadata_mut().insert("tl.replay".into(), "1".into());
        }
        Self { slots, enabled, positional, ..Self::default() }
    }

    fn keep(&mut self, bytes: usize, limit: usize) -> bool {
        self.enabled &= self.retained + bytes <= (limit / 4).min(32 << 20);
        if self.enabled {
            self.retained += bytes;
        }
        self.enabled
    }

    pub(super) fn rewind(&mut self) {
        for prefix in self.streams.values_mut() {
            prefix.index = 0;
            prefix.offset = 0;
        }
        let reported = std::mem::take(&mut self.reported);
        for cursor in self.slots.values_mut() {
            if reported {
                cursor.reached = cursor.reached.max((cursor.consumed, cursor.closed));
            }
            cursor.next = 0;
            cursor.delivered = 0;
            cursor.eof = false;
        }
    }

    // Frame boundaries may shift between attempts. Compare the full schema
    // including port and parent routing, as well as ordered logical values.
    pub(super) fn suffix(
        &mut self,
        mut batch: RecordBatch,
        bytes: usize,
        limit: usize,
    ) -> Result<Option<RecordBatch>> {
        if !self.enabled && self.streams.is_empty() {
            return Ok(Some(batch));
        }
        // Aligned tuple legs flush independently. Named alternatives share
        // one route, so A,B,A must never replay as A,A,B.
        let key = if self.positional {
            batch
                .schema_ref()
                .metadata()
                .get("tl.port")
                .ok_or_else(|| runtime("missing worker port"))?
                .clone()
        } else {
            String::new()
        };
        let prefix = self.streams.entry(key.clone()).or_default();
        while let Some(prior) = prefix.output.get(prefix.index) {
            let left = prior.num_rows() - prefix.offset;
            let n = left.min(batch.num_rows());
            if (left == 0) != (batch.num_rows() == 0) || prior.slice(prefix.offset, n) != batch.slice(0, n) {
                return Err(runtime("worker replay changed an emitted prefix"));
            }
            prefix.offset += n;
            if n == left {
                prefix.index += 1;
                prefix.offset = 0;
            }
            if batch.num_rows() == n {
                return Ok(None);
            }
            batch = batch.slice(n, batch.num_rows() - n);
        }
        if self.keep(bytes, limit) {
            let prefix = self.streams.get_mut(&key).unwrap();
            prefix.output.push(batch.clone());
            prefix.index += 1;
        }
        Ok(Some(batch))
    }

    pub(super) fn report(&mut self, bytes: &[u8]) -> Result<()> {
        let rows: Vec<(&str, (usize, bool))> = serde_json::from_slice(bytes).map_err(runtime)?;
        if self.slots.is_empty() || rows.len() != self.slots.len() || !rows.is_sorted_by(|a, b| a.0 < b.0) {
            return Err(runtime("invalid worker replay slots"));
        }
        for (slot, (count, eof)) in rows {
            let cursor = self.slots.get_mut(slot).ok_or_else(|| runtime("unknown replay slot"))?;
            if count > cursor.delivered || eof != cursor.eof || (eof && count != cursor.delivered) {
                return Err(runtime("invalid consumed iterator position"));
            }
            cursor.consumed = count;
            cursor.closed = eof;
        }
        self.reported = true;
        Ok(())
    }

    /// Whether the attempt emitted and read everything that the ones before
    /// it had. An attempt may fail sooner than that and still be repeated,
    /// but it cannot succeed or become a checkpoint.
    pub(super) fn complete(&self) -> bool {
        self.streams.values().all(|p| p.index == p.output.len())
            && (self.slots.is_empty() || self.reported)
            && !self.shorter()
    }

    /// Whether the attempt read less than an earlier one reported.
    pub(super) fn shorter(&self) -> bool {
        self.slots.values().any(|c| (c.consumed, c.closed) < c.reached)
    }

    pub(super) fn record(&self, sink: &mut impl Output) {
        if let Some(trace) = sink.consumed() {
            *trace = Some(
                self.slots.iter().map(|(slot, c)| (slot.clone(), (c.consumed as u64, c.closed))).collect(),
            );
        }
    }
}

/// Remove the failures an attempt reported if it emitted no row. Those rows
/// can be retried without verifying any partial output.
fn rejected(
    sink: &mut CheckedOutput<'_, impl Output>,
    (missing, rows): (usize, u64),
) -> Option<(Vec<(u32, String)>, tl_core::Error)> {
    if sink.rows().values().sum::<u64>() != rows {
        return None;
    }
    let added = sink.missing().filter(|m| m.len() > missing)?.split_off(missing);
    let detail = tl_core::Error::Call(added[0].1.clone());
    Some((added, detail))
}

impl Turn<'_, '_> {
    pub async fn run(
        mut self,
        stage: &Stage,
        mut active: Option<Session>,
        sink: &mut CheckedOutput<'_, impl Output>,
        task: Task<'_>,
    ) -> Result<Option<Session>> {
        if !self.op.actors.is_empty() {
            active.get_or_insert_default();
        }
        let mut attempts = Attempts::start(task)?.spend(self.spent)?;
        let unit = task.units.first().ok_or(tl_core::Error::PlanStale)?.clone();
        let mut next = InputEvent::Ready { unit, rows: sink.scopes() };
        loop {
            let action = attempts.step(next)?.pop().ok_or(tl_core::Error::PlanStale)?;
            let delay = match action {
                Action::Invoke { rows } if u64::from(rows) == sink.scopes() => {
                    // A previous expansion page cannot certify progress
                    // after the current turn loses its worker.
                    if let Some(trace) = sink.consumed() {
                        *trace = None;
                    }
                    let before = (sink.missing().map_or(0, |m| m.len()), sink.rows().values().sum::<u64>());
                    next = match self.attempt(stage, &mut active, sink, attempts.timeout).await {
                        Ok(()) => match rejected(sink, before) {
                            // Rows reported as failed before any output are
                            // one failed attempt. Restore them if it was the last.
                            Some((rows, detail)) => match attempts.step(InputEvent::Failed(detail))?.pop() {
                                Some(Action::RetryAfterMs(delay)) => {
                                    self.backoff(&mut active, delay).await;
                                    InputEvent::RetryDue
                                }
                                Some(Action::Fail(_)) => {
                                    sink.missing().ok_or(tl_core::Error::PlanStale)?.extend(rows);
                                    self.replay.record(sink);
                                    return Ok(active);
                                }
                                _ => return Err(tl_core::Error::PlanStale),
                            },
                            None => InputEvent::End,
                        },
                        Err(err) if self.retryable => InputEvent::Failed(err),
                        Err(err) => return Err(err),
                    };
                    continue;
                }
                Action::Finish => {
                    self.replay.record(sink);
                    return Ok(active);
                }
                Action::Fail(error) => return Err(error),
                Action::RetryAfterMs(delay) => delay,
                _ => return Err(tl_core::Error::PlanStale),
            };
            next = InputEvent::RetryDue;
            self.backoff(&mut active, delay).await;
        }
    }

    /// After an actor call's deadline the interpreter may still be inside
    /// the call. Discard it so its effects never reach the journal. A retry
    /// restores the state recorded before the call and replays only it.
    pub(super) async fn expired(
        &mut self,
        kept: &mut Option<Peer>,
        journals: &Map<tl_graph::ActorId, Journal>,
        restart: Option<Vec<u8>>,
    ) -> Result<()> {
        let Some(repeatable) = self.timed_out.take() else { return Ok(()) };
        if let Some(mut lost) = kept.take() {
            lost.child.failed().await?;
        }
        let before = self
            .op
            .actors
            .first()
            .and_then(|actor| journals.get(actor))
            .and_then(Journal::last)
            .map(<[u8]>::to_vec)
            .or(restart);
        if repeatable && self.op.hints.contains_key("retries") {
            self.retryable = before.is_some();
            self.previous = before;
        }
        Ok(())
    }

    async fn backoff(&mut self, active: &mut Option<Session>, delay: u64) {
        if let Some(session) = active {
            session.peer = None;
        }
        sleep(Duration::from_millis(delay)).await;
        self.retryable = false;
        self.replay.rewind();
    }

    pub(super) async fn page(&mut self, socket: &mut UnixStream) -> Result<()> {
        let bytes = read(socket, CONTROL.min(self.limit)).await?;
        let slot = std::str::from_utf8(&bytes).map_err(runtime)?;
        if let Some(cursor) = self.replay.slots.get_mut(slot)
            && let Some((file, rows, more)) = cursor.pages.get(cursor.next)
        {
            file.send(socket).await?;
            cursor.next += 1;
            cursor.delivered += rows;
            cursor.eof = !more;
            return Ok(());
        }
        let (mut batch, more) = self.cursors.pull(slot).await?;
        if let Some(blobs) = &mut self.blobs {
            blobs.input(&batch)?;
        }
        if more {
            batch
                .schema_metadata_mut()
                .insert("tl.more".into(), serde_json::to_string(&[slot]).map_err(runtime)?);
        }
        let rows = batch.num_rows();
        let limit = self.limit - self.replay.retained;
        let file =
            tokio::task::spawn_blocking(move || ipc::encode(&batch, limit)).await.map_err(runtime)??;
        file.send(socket).await.map_err(runtime)?;
        let keep = self.replay.keep(file.size() as usize, self.limit);
        if let Some(cursor) = self.replay.slots.get_mut(slot) {
            if keep {
                let page = if self.replay.files < FILES {
                    self.replay.files += 1;
                    Page::Shared(file)
                } else {
                    Page::Copied(bytes::Bytes::copy_from_slice(&file.map()?))
                };
                cursor.pages.push((page, rows, more));
            }
            cursor.next += 1;
            cursor.delivered += rows;
            cursor.eof = !more;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ArrayRef, Int64Array};
    use std::sync::Arc;

    fn batch(port: &str, values: &[i64]) -> RecordBatch {
        let column: ArrayRef = Arc::new(Int64Array::from(values.to_vec()));
        let mut frame = RecordBatch::try_from_iter([("value", column)]).unwrap();
        frame.schema_metadata_mut().insert("tl.port".into(), port.into());
        frame
    }

    #[test]
    fn tuple_legs_can_flush_at_new_boundaries_but_routes_remain_ordered() -> Result<()> {
        for positional in [false, true] {
            let mut r = Replay { enabled: true, positional, ..Default::default() };
            for (p, n) in [("0", 1), ("1", 3), ("0", 2), ("1", 4)] {
                assert!(r.suffix(batch(p, &[n]), 100, 65536)?.is_some());
            }
            r.rewind();
            let first = r.suffix(batch("0", &[1, 2]), 100, 65536);
            if !positional {
                assert!(first.is_err());
                continue;
            }
            assert!(first?.is_none());
            assert!(!r.complete());
            let suffix = r.suffix(batch("1", &[3, 4, 5]), 100, 65536)?;
            assert_eq!(suffix, Some(batch("1", &[5])));
            assert!(r.complete());
        }
        Ok(())
    }
}
