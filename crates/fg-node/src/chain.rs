//! The node side of a chain (core-model §2 "Chains"): the open link of one stateful call, what
//! it read and where its yields go.
//!
//! A chain starts at the link the decision names (`Start.from`), with the state of the link
//! before it, and reads each producer after that link's spans. The open link hashes what it reads
//! as it reads it (`fg_logic::chain::InputDigest`), numbers its yields `[block, k, i]` (or
//! `[last input pos] ++ [bucket, i]` for `by=`) and stamps them `H(link_{k-1}, running input
//! digest, i)`. It closes only at a checkpoint, at the end of a pass or input, or at return.
//! Closing link k replaces the stored link k: its rows are voided. When the closed state digest
//! equals the one the stored link k+1 started from, that link is a cutoff candidate: if the reads
//! that follow hash to its input digest, it hits and keeps its rows (early cutoff; never `by=`).
#![allow(dead_code)] // Wired by N-cell's `engine::build` (request R3).

use arrow_array::builder::{FixedSizeBinaryBuilder, StringBuilder};
use arrow_array::{Array, ArrayRef, ListArray, RecordBatch, RecordBatchOptions, StructArray};
use arrow_array::{UInt32Array, UInt64Array, cast::AsArray};
use arrow_schema::{DataType, Field, Schema};
use fg_logic::chain::{InputDigest, link_key, state_digest};
use fg_logic::ir::OpSpec;
use fg_model::formats::{Loc, row_column};
use fg_model::ids::{Domain, FileId, Key, NEG_INF, Pos, TableId};
use fg_model::part::{ChainRecord, LinkRecord, ReadSpan, ValueRecord};
use fg_model::record::{ChainKind, ChainStatus};
use fg_model::{Error, Result};
use futures::future::BoxFuture;
use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

/// Stand-in for `LeaseState.chains` (request R1): where a chain starts in this lease.
#[derive(Clone, Debug, Default, PartialEq)]
pub(crate) struct Start {
    pub call_key: Key,
    /// The chain's block, kept across runs.
    pub block: i64,
    /// The first link to compute; 0 is a fresh start.
    pub from: u64,
    /// Stored links `k >= from - 1`, in `k` order.
    pub links: Vec<LinkRecord>,
}

/// A closed link: its record, the stored rows it replaces, and a cutoff candidate.
#[derive(Debug, PartialEq)]
pub(crate) struct Closed {
    pub link: LinkRecord,
    pub voids: Vec<Loc>,
    /// The stored next link, which hits if the next reads hash to its input digest.
    pub cutoff: Option<LinkRecord>,
}

/// One open chain on a node.
pub(crate) struct Chain {
    pub call_key: Key,
    pub op_key: Key,
    pub block: i64,
    pub kind: ChainKind,
    /// The number of the open link, and its yields since its start (or, for `by=`, since the
    /// last row read).
    pub k: u64,
    pub i: u64,
    pub read_version: u64,
    pub limit: Option<u64>,
    /// `by=`: yields are placed `[last input pos] ++ [bucket, i]`.
    pub bucket: Option<u32>,
    /// The checkpoint of link `k - 1`, which a call started now resumes from.
    pub state: Option<String>,
    prev_state: Key,
    prev_key: Key,
    digest: InputDigest,
    spans: BTreeMap<u32, ReadSpan>,
    rows: Vec<Loc>,
    /// Per producer: the last position the restart link read, and the last one read since.
    after: BTreeMap<u32, Pos>,
    last: BTreeMap<u32, Pos>,
    latest: Option<Pos>,
    /// Rows read in the current pass, per producer (`_cursor.offset`).
    pub offsets: BTreeMap<u32, u64>,
    /// Stored links at and after `k`, replaced or kept as the chain passes them.
    ahead: VecDeque<LinkRecord>,
}

impl Chain {
    /// Opens the chain at `start.from`, resuming from the stored link before it.
    pub fn open(op_key: Key, kind: ChainKind, read_version: u64, start: Start) -> Chain {
        let Start { call_key, block, from, links } = start;
        let base = links.iter().find(|l| from > 0 && l.k == from - 1);
        let after: BTreeMap<u32, Pos> =
            base.iter().flat_map(|b| &b.reads).filter_map(|r| Some((r.producer, r.hi.clone()?))).collect();
        let (prev_state, prev_key) = match base {
            Some(b) => (state_digest(b.state.as_deref()), b.key),
            None => (call_key, call_key),
        };
        Chain {
            call_key,
            op_key,
            block,
            kind,
            k: from,
            i: 0,
            read_version,
            limit: None,
            bucket: None,
            state: base.and_then(|b| b.state.clone()),
            prev_state,
            prev_key,
            digest: InputDigest::default(),
            spans: BTreeMap::new(),
            rows: vec![],
            last: after.clone(),
            after,
            latest: None,
            offsets: BTreeMap::new(),
            ahead: links.into_iter().filter(|l| l.k >= from).collect(),
        }
    }

    /// The rows of `batch` (with `_pos`) after the restart link's reads of `producer`.
    pub fn unread(&self, producer: u32, batch: &RecordBatch) -> Result<RecordBatch> {
        let Some(after) = self.after.get(&producer) else { return Ok(batch.clone()) };
        let skip = positions(batch)?.iter().take_while(|p| *p <= after).count();
        Ok(batch.slice(skip, batch.num_rows() - skip))
    }

    /// Hashes the rows of `batch` (with `_pos` and `__fg_h`) read from `producer`.
    pub fn read(&mut self, producer: u32, batch: &RecordBatch) -> Result<()> {
        let pos = positions(batch)?;
        let stamps = column(batch, "__fg_h")?.as_fixed_size_binary();
        for (i, p) in pos.iter().enumerate() {
            self.digest.row(producer, &Key(stamps.value(i).try_into().expect("16-byte stamps")), &[]);
            let span = self.span(producer);
            span.lo.get_or_insert_with(|| p.clone());
            span.hi = Some(p.clone());
        }
        let Some(last) = pos.last() else { return Ok(()) };
        *self.offsets.entry(producer).or_default() += pos.len() as u64;
        (self.latest, self.i) = (Some(last.clone()), if self.bucket.is_some() { 0 } else { self.i });
        self.last.insert(producer, last.clone());
        Ok(())
    }

    /// The end of `producer`'s pass or input, after the last position read.
    pub fn end(&mut self, producer: u32) {
        self.digest.end(producer, &self.last.get(&producer).cloned().unwrap_or_default());
        self.span(producer).end = true;
    }

    /// Whether every span of stored link `c` is read.
    pub fn covers(&self, c: &LinkRecord) -> bool {
        let done = |r: &ReadSpan| match r.end {
            true => self.spans.get(&r.producer).is_some_and(|s| s.end),
            false => self.last.get(&r.producer) >= r.hi.as_ref(),
        };
        c.reads.iter().all(done)
    }

    fn span(&mut self, producer: u32) -> &mut ReadSpan {
        let span = ReadSpan { producer, lo: None, hi: None, end: false };
        self.spans.entry(producer).or_insert(span)
    }

    /// Adds `_pos`, `__fg_h` and, when `cursor` names a stream `(table, pass)`, `_cursor` to the
    /// records yielded; the rows land in the open link.
    pub fn place(&mut self, body: RecordBatch, cursor: Option<(&str, u32)>) -> Result<RecordBatch> {
        let n = body.num_rows();
        let (mut stamps, mut pos) = (FixedSizeBinaryBuilder::with_capacity(n, 16), vec![]);
        for _ in 0..n {
            let prefix = match self.bucket {
                Some(b) => [self.latest.as_ref().map_or(&[NEG_INF][..], |p| &p.0), &[b as i64]].concat(),
                None => vec![self.block, self.k as i64],
            };
            pos.push(Pos(prefix).child(self.i as i64));
            let running = self.digest.running();
            stamps.append_value(fg_logic::keys::yield_stamp(&self.prev_key, &running, self.i).0)?;
            self.i += 1;
        }
        let (mut fields, mut cols) = (body.schema().fields().to_vec(), body.columns().to_vec());
        let mut add = |name: &str, col: ArrayRef| {
            fields.push(Arc::new(Field::new(name, col.data_type().clone(), false)));
            cols.push(col);
        };
        add("_pos", Arc::new(Pos::to_arrow(&pos)));
        add("__fg_h", Arc::new(stamps.finish()));
        if let Some((table, pass)) = cursor {
            let Some(DataType::Struct(f)) = row_column("_cursor") else { unreachable!("a struct column") };
            let mut tables = StringBuilder::new();
            (0..n).for_each(|_| tables.append_value(table));
            let offset = self.offsets.get(&0).copied().unwrap_or(0);
            let cols: Vec<ArrayRef> = vec![
                Arc::new(tables.finish()),
                Arc::new(UInt64Array::from(vec![self.read_version; n])),
                Arc::new(UInt32Array::from(vec![pass; n])),
                Arc::new(UInt64Array::from(vec![offset; n])),
            ];
            add("_cursor", Arc::new(StructArray::new(f, cols, None)));
        }
        let options = RecordBatchOptions::new().with_row_count(Some(n));
        Ok(RecordBatch::try_new_with_options(Arc::new(Schema::new(fields)), cols, &options)?)
    }

    /// Rows of the open link, as written.
    pub fn wrote(&mut self, loc: Loc) {
        self.rows.push(loc);
    }

    fn input(&self) -> Key {
        self.digest.clone().finish(self.limit)
    }

    /// Closes the open link with checkpoint blob `state` and opens the next one.
    pub fn close(&mut self, state: Option<String>) -> Closed {
        let input_digest = self.input();
        let link = LinkRecord {
            call_key: self.call_key,
            k: self.k,
            key: link_key(&self.op_key, &self.prev_state, &input_digest),
            prev_state: self.prev_state,
            state,
            input_digest,
            read_version: self.read_version,
            reads: std::mem::take(&mut self.spans).into_values().collect(),
            rows: std::mem::take(&mut self.rows),
        };
        let voids = self.pass(self.k);
        let cutoff = self.advance(link.state.clone(), link.key);
        Closed { link, voids, cutoff: cutoff.filter(|_| self.bucket.is_none()) }
    }

    /// The stored open link `c`, whose spans were read: a hit keeps it and returns the next
    /// candidate; a miss returns `Err(())` and the call restarts from the last state.
    pub fn check(&mut self, c: &LinkRecord) -> std::result::Result<Option<LinkRecord>, ()> {
        if self.input() != c.input_digest || c.k != self.k {
            return Err(());
        }
        self.pass(c.k);
        Ok(self.advance(c.state.clone(), c.key))
    }

    /// The chain returned or failed: stored links from the open one on are replaced.
    pub fn finish(&mut self) -> Vec<Loc> {
        self.ahead.drain(..).flat_map(|l| l.rows).collect()
    }

    /// Drops the open link (a restart after the last closed one); its rows are voided.
    pub fn reopen(&mut self) -> Vec<Loc> {
        (self.i, self.digest, self.last) = (0, InputDigest::default(), self.after.clone());
        self.spans.clear();
        self.offsets.clear();
        std::mem::take(&mut self.rows)
    }

    /// The seed of a call started at the open link: the call key's, or after a checkpoint the
    /// worker's reseed, `derive(Link, [call key, state digest])` (`worker.link_seed`).
    pub fn seed(&self) -> u64 {
        let digest = self.state.as_deref().map(|s| state_digest(Some(s)));
        let key = digest.map(|d| Key::derive(Domain::Link, &[&self.call_key.0, &d.0]));
        fg_logic::keys::seed(&key.unwrap_or(self.call_key))
    }

    /// Drops stored links up to `k`, returning the rows of link `k` (replaced by the open one).
    fn pass(&mut self, k: u64) -> Vec<Loc> {
        let mut voids = vec![];
        while let Some(l) = self.ahead.pop_front_if(|l| l.k <= k) {
            if l.k == k {
                voids = l.rows;
            }
        }
        voids
    }

    /// Opens link `k + 1` after state `state`; returns the stored link that starts from it.
    fn advance(&mut self, state: Option<String>, key: Key) -> Option<LinkRecord> {
        (self.prev_state, self.prev_key) = (state_digest(state.as_deref()), key);
        (self.state, self.k, self.i, self.digest) = (state, self.k + 1, 0, InputDigest::default());
        (self.after, self.spans) = (self.last.clone(), BTreeMap::new());
        self.ahead.front().filter(|l| l.k == self.k && l.prev_state == self.prev_state).cloned()
    }

    /// The chain's catalog record.
    pub fn record(&self, status: ChainStatus) -> ChainRecord {
        let (call_key, op_key, block, kind, links) =
            (self.call_key, self.op_key, self.block, self.kind, self.k);
        let seed = fg_logic::keys::seed(&self.call_key);
        ChainRecord { call_key, op_key, block, kind, status, links, seed }
    }
}

/// What the call sinks: N-cell's `engine::Sink` plus checkpoint blobs (request R2).
pub(crate) trait Sink: Send {
    /// Writes yielded rows; returns where they landed.
    fn rows(&mut self, batch: RecordBatch) -> BoxFuture<'_, Result<Loc>>;
    /// Packs `bytes` as a blob that publishes before its PUT lands (O-R9); returns its hash.
    fn blob(&mut self, bytes: Vec<u8>) -> BoxFuture<'_, Result<String>>;
    fn put(&mut self, out: Out);
}

/// What a driver sinks besides rows and blobs.
#[derive(Debug)]
pub(crate) enum Out {
    Void(FileId, Vec<u32>),
    /// Files read live: the next part depends on them.
    Read(Vec<FileId>),
    Link(LinkRecord),
    Chain(ChainRecord),
    Value(ValueRecord),
    Error(RecordBatch),
}

/// An input event, by input number (an index into `Spec.streams`).
#[derive(Clone, Debug)]
pub(crate) enum Event {
    /// Rows with `_pos` and `__fg_h`, from `file`.
    Rows {
        input: u32,
        batch: RecordBatch,
        file: FileId,
    },
    End {
        input: u32,
    },
}

/// A stream parameter and the table it reads.
#[derive(Clone, Debug)]
pub(crate) struct Stream {
    pub param: String,
    pub table: String,
    pub id: TableId,
    pub columns: Vec<String>,
}

/// What one Range call runs.
#[derive(Clone, Debug)]
pub(crate) struct Spec {
    pub op: OpSpec,
    pub kind: ChainKind,
    /// In `Call.streams` order.
    pub streams: Vec<Stream>,
    /// One row of the other arguments.
    pub args: RecordBatch,
    pub read_version: u64,
    /// The Value a returning call stores, if any.
    pub value: Option<String>,
    pub retries: u32,
}

/// The bytes of a checkpoint body `[state: large_binary]` (or `binary`).
pub(crate) fn state(body: &RecordBatch) -> Result<Vec<u8>> {
    let col = column(body, "state")?;
    let bytes = match col.data_type() {
        DataType::LargeBinary => col.as_binary::<i64>().iter().next().flatten(),
        DataType::Binary => col.as_binary::<i32>().iter().next().flatten(),
        _ => None,
    };
    bytes.map(<[u8]>::to_vec).ok_or_else(|| Error::Invalid("a checkpoint is one binary state".into()))
}

/// A return value's bytes: one Arrow IPC stream.
pub(crate) fn ipc(batch: &RecordBatch) -> Result<Vec<u8>> {
    use lance::deps::datafusion::arrow::ipc::writer::StreamWriter;
    let mut w = StreamWriter::try_new(vec![], &batch.schema())?;
    w.write(batch)?;
    Ok(w.into_inner()?)
}

pub(crate) fn column<'a>(batch: &'a RecordBatch, name: &str) -> Result<&'a ArrayRef> {
    batch.column_by_name(name).ok_or_else(|| Error::Invalid(format!("no column {name}")))
}

pub(crate) fn positions(batch: &RecordBatch) -> Result<Vec<Pos>> {
    let list = column(batch, "_pos")?.as_any().downcast_ref::<ListArray>();
    Pos::from_arrow(list.ok_or_else(|| Error::Invalid("_pos is a list".into()))?)
}
