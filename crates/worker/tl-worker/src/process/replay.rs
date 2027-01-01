//! What a call took and delivered, so that its next attempt can repeat it. That attempt gets the same input, and
//! its output has to start with what earlier ones delivered.
use std::sync::Arc;

use arrow_array::RecordBatch;
use tl_core::{Map, Result, runtime};
use tl_exec::IteratorPositions;
use tl_graph::OpNode;
#[cfg(target_os = "linux")]
use tl_mesh::SealedMemfd;
use tokio::net::UnixStream;

use super::evidence::{Evidence, UnitEvidence};
use super::frame::{Frame, FrameMode};

/// Input and output that one call keeps. A call beyond that can only be repeated before it starts.
pub(crate) const RETAINED: u64 = 32 << 20;
/// Input pages that stay open as shared files. A live producer sends many small pages, so later ones are copied.
const FILES: usize = 64;
/// What a kept frame takes besides its rows. A joined frame splits into one for each parent.
const FRAME: usize = 256;

enum Page {
    Whole(Arc<Frame>),
    Copied(bytes::Bytes),
}

impl Page {
    async fn send(&self, socket: &mut UnixStream) -> Result<()> {
        match self {
            Self::Whole(frame) => frame.send(socket).await,
            #[cfg(target_os = "linux")]
            Self::Copied(data) => Frame::Shared(SealedMemfd::new(data)?).send(socket).await,
            #[cfg(not(target_os = "linux"))]
            Self::Copied(data) => Frame::Inline(data.clone()).send(socket).await,
        }
    }
}

/// One iterator argument.
#[derive(Default)]
struct Cursor {
    pages: Vec<(Page, u64, bool)>,
    next: usize,
    /// Rows that this attempt was given, and whether they were the last.
    given: (u64, bool),
    /// Rows that it says it took.
    taken: (u64, bool),
    /// The furthest position that any earlier attempt reported.
    reached: (u64, bool),
}

/// The output of earlier attempts, and how much of it this one has repeated.
#[derive(Default)]
struct Prefix {
    output: Vec<RecordBatch>,
    index: usize,
    offset: usize,
}

#[derive(Default)]
pub(crate) struct Replay {
    cursors: Map<String, Cursor>,
    streams: Map<String, Prefix>,
    enabled: bool,
    retained: u64,
    files: usize,
    /// The legs of a tuple arrive independently. Named alternatives share one order.
    by_port: bool,
    /// The worker was asked for its iterator positions, and gave them.
    asked: bool,
    reported: bool,
    /// Present if a retry of the run has to repeat this call.
    evidence: Option<Evidence>,
}

impl Replay {
    /// `repeats` tells whether the call may have another attempt. One with secrets keeps nothing.
    pub fn new<'a>(op: &OpNode, cursors: impl Iterator<Item = &'a String>, repeats: bool) -> Self {
        Self {
            cursors: cursors.map(|slot| (slot.clone(), Cursor::default())).collect(),
            enabled: repeats && op.secret_names().is_empty(),
            by_port: op.outputs.len() > 1 && !op.routes_alternatives(),
            ..Self::default()
        }
    }

    /// Repeat what earlier runs left of this call as well, and leave the same for later ones.
    pub fn follow(mut self, kept: Option<UnitEvidence>) -> Self {
        self.evidence = kept.map(Evidence::new);
        if let Some(evidence) = &self.evidence {
            for (slot, cursor) in &mut self.cursors {
                cursor.reached = evidence.reached(slot);
            }
        }
        self
    }

    /// Keep the evidence of a call that failed for good.
    pub fn save(&self) -> Result<()> {
        let Some(evidence) = &self.evidence else { return Ok(()) };
        let furthest = |cursor: &Cursor| {
            if self.reported { cursor.reached.max(cursor.taken) } else { cursor.reached }
        };
        evidence.save(self.cursors.iter().map(|(slot, cursor)| (slot.clone(), furthest(cursor))).collect())
    }

    /// Whether attempts have to report their iterator positions.
    pub fn needs_positions(&self) -> bool {
        self.has_cursors() && (self.enabled || self.evidence.is_some())
    }

    /// Whether another attempt can repeat this one, whatever it did.
    pub fn enabled(&self) -> bool {
        self.enabled
    }

    pub fn has_cursors(&self) -> bool {
        !self.cursors.is_empty()
    }

    /// Start an attempt. `asked` if the worker is to report its iterator positions.
    pub fn begin(&mut self, asked: bool) {
        let reported = std::mem::take(&mut self.reported);
        self.asked = asked;
        for prefix in self.streams.values_mut() {
            (prefix.index, prefix.offset) = (0, 0);
        }
        for cursor in self.cursors.values_mut() {
            if reported {
                cursor.reached = cursor.reached.max(cursor.taken);
            }
            (cursor.next, cursor.given, cursor.taken) = (0, (0, false), (0, false));
        }
    }

    fn keep(&mut self, bytes: usize) -> bool {
        self.enabled = self.enabled && self.retained + bytes as u64 <= RETAINED;
        if self.enabled {
            self.retained += bytes as u64;
        }
        self.enabled
    }

    /// Send the next page of `slot` again. Returns false if no attempt has read that far.
    pub async fn resend(&mut self, slot: &str, socket: &mut UnixStream) -> Result<bool> {
        let Some(cursor) = self.cursors.get_mut(slot) else { return Ok(false) };
        let Some((page, rows, more)) = cursor.pages.get(cursor.next) else { return Ok(false) };
        page.send(socket).await?;
        cursor.next += 1;
        cursor.given = (cursor.given.0 + rows, !more);
        Ok(true)
    }

    /// Keep a new page of `slot`, which no attempt has seen yet. Another one gets it again, whether this one
    /// takes it or not.
    pub fn store(
        &mut self,
        slot: &str,
        frame: &Arc<Frame>,
        mode: FrameMode,
        (rows, more): (u64, bool),
    ) -> Result<()> {
        if !self.keep(frame.len()) {
            return Ok(());
        }
        let Some(cursor) = self.cursors.get_mut(slot) else { return Ok(()) };
        let page = match (&**frame, mode) {
            (Frame::Shared(file), FrameMode::Memfd) if self.files >= FILES => {
                Page::Copied(bytes::Bytes::copy_from_slice(&file.map()?))
            }
            (Frame::Shared(_), _) => {
                self.files += 1;
                Page::Whole(frame.clone())
            }
            (Frame::Inline(_), _) => Page::Whole(frame.clone()),
        };
        cursor.pages.push((page, rows, more));
        Ok(())
    }

    /// The worker got a new page of `slot`.
    pub fn sent(&mut self, slot: &str, (rows, more): (u64, bool)) {
        if let Some(cursor) = self.cursors.get_mut(slot) {
            cursor.next += 1;
            cursor.given = (cursor.given.0 + rows, !more);
        }
    }

    /// What no earlier attempt delivered of a frame with these parts, one for each parent. `bytes` is the size of
    /// the whole.
    pub fn fresh(&mut self, frames: Vec<RecordBatch>, bytes: usize) -> Result<Vec<RecordBatch>> {
        let mut fresh = frames;
        if self.enabled || !self.streams.is_empty() {
            let frames = std::mem::take(&mut fresh);
            for (place, frame) in frames.into_iter().enumerate() {
                fresh.extend(self.suffix(frame, if place == 0 { bytes } else { FRAME })?);
            }
        }
        for frame in &fresh {
            let stream = self.stream(frame);
            if let Some(evidence) = &mut self.evidence {
                evidence.add(&stream, frame)?;
            }
        }
        Ok(fresh)
    }

    /// The part of the output with an order of its own that a frame belongs to.
    fn stream(&self, frame: &RecordBatch) -> String {
        let port = frame.schema_ref().metadata().get("tl.port").filter(|_| self.by_port);
        port.cloned().unwrap_or_default()
    }

    /// The rows of an output frame that no earlier attempt delivered. Frames may end elsewhere this time, so
    /// their schemas with the routes and their ordered values are compared.
    fn suffix(&mut self, mut batch: RecordBatch, bytes: usize) -> Result<Option<RecordBatch>> {
        let key = self.stream(&batch);
        let prefix = self.streams.entry(key.clone()).or_default();
        while let Some(earlier) = prefix.output.get(prefix.index) {
            let left = earlier.num_rows() - prefix.offset;
            let rows = left.min(batch.num_rows());
            if (left == 0) != (batch.num_rows() == 0)
                || earlier.slice(prefix.offset, rows) != batch.slice(0, rows)
            {
                return Err(runtime("the worker replay changed an emitted prefix"));
            }
            prefix.offset += rows;
            if rows == left {
                (prefix.index, prefix.offset) = (prefix.index + 1, 0);
            }
            if rows == batch.num_rows() {
                return Ok(None);
            }
            batch = batch.slice(rows, batch.num_rows() - rows);
        }
        if self.keep(bytes)
            && let Some(prefix) = self.streams.get_mut(&key)
        {
            prefix.output.push(batch.clone());
            prefix.index += 1;
        }
        Ok(Some(batch))
    }

    /// The rows that this attempt was given of each iterator, and whether it saw the end.
    pub fn given(&self) -> IteratorPositions {
        self.cursors.iter().map(|(slot, cursor)| (slot.clone(), cursor.given)).collect()
    }

    /// Whether the worker has yet to report its iterator positions.
    pub fn expects_positions(&self) -> bool {
        self.asked && !self.reported
    }

    /// The positions of the worker, which cannot be past what it was given.
    pub fn report(&mut self, positions: IteratorPositions) {
        for (slot, position) in positions {
            if let Some(cursor) = self.cursors.get_mut(&slot) {
                cursor.taken = position;
            }
        }
        self.reported = true;
    }

    /// Check that a complete attempt read and delivered everything that those before it had. One that fails
    /// may stop sooner.
    pub fn check(&self) -> Result<()> {
        if self.reported && self.cursors.values().any(|cursor| cursor.taken < cursor.reached) {
            return Err(runtime("the worker replay ended before an earlier iterator position"));
        }
        if self.streams.values().any(|prefix| prefix.index < prefix.output.len())
            || self.evidence.as_ref().is_some_and(|evidence| !evidence.repeated())
        {
            return Err(runtime("the worker replay ended within an emitted prefix"));
        }
        if self.expects_positions() {
            return Err(runtime("the worker reported no iterator position"));
        }
        Ok(())
    }

    /// The reported positions, if they belong to all of the output.
    pub fn consumed(&self) -> Option<IteratorPositions> {
        (self.reported && self.check().is_ok())
            .then(|| self.cursors.iter().map(|(slot, cursor)| (slot.clone(), cursor.taken)).collect())
    }
}

#[cfg(test)]
#[path = "replay_tests.rs"]
mod tests;
