//! Serving stream parameters to a running call (`Read` / `Rows`, design §3.1, §3.5). Each
//! `iter()` over a parameter is a new pass from the start. A first pass over an input
//! produced in this job reads its live log; every other pass reads the version committed
//! when the pass starts. Rows arrive in table order, after the call's selection: its `by=`
//! bucket, or its DDP rank (rows dealt round robin, the same number per rank).

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

use arrow::array::{BooleanArray, RecordBatch};
use arrow::compute::filter_record_batch;
use datafusion::execution::SendableRecordBatchStream;
use fg_core::{Error, Result};
use fg_graph::streaming::{LiveLog, PassRead, ReadOrder, StreamRead};
use fg_store::cache::hash_row_values;
use fg_store::sql::{Params, Snapshot};
use futures::StreamExt;
use futures::future::BoxFuture;

use super::stream::CursorEntry;
use crate::execution::runtime::Ctx;
use crate::execution::util::{extract, strings};
use crate::execution::worker::StreamFeed;

/// Where a stream parameter's rows come from.
#[derive(Clone)]
pub(crate) enum Source {
    /// A version fixed at job start (an unlisted input); 0 = never written.
    Fixed { table: String, version: u64 },
    /// Produced in this job: the first pass reads the live log.
    Live {
        table: String,
        log: Arc<LiveLog>,
        kept: Kept,
    },
}

/// What of a live input is stored.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kept {
    /// Rows and columns: later passes read the committed version.
    All,
    /// A column read is `store=False`: every pass reads the log.
    Rows,
    /// The rows are `store=False` (a batcher): every pass reads the log, and a position in it
    /// stands for the read positions its producer had when it emitted that row.
    Nothing,
}

impl Source {
    pub fn table(&self) -> &str {
        match self {
            Source::Fixed { table, .. } | Source::Live { table, .. } => table,
        }
    }
}

#[derive(Clone)]
pub(crate) struct Param {
    pub name: String,
    pub source: Source,
    /// A Column passed to the stream parameter: its values instead of whole rows.
    pub column: Option<(String, Vec<String>)>,
}

/// Which rows of each stream this call sees.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Select {
    All,
    /// `by=`: rows whose key hashes to this bucket.
    Bucket {
        index: u32,
    },
    /// A DDP rank: raw rows `i` with `i % ranks == rank`, in complete groups only.
    Rank {
        rank: u32,
        ranks: u32,
    },
}

/// A bucket's rows of a first pass, handed over by its op's shared reader (`by=`), each
/// batch with the source rows the reader had read through it.
pub(crate) type Pushed = tokio::sync::mpsc::Receiver<(u64, RecordBatch)>;

/// The `by=` bucket of a row from the hash of its key.
pub(crate) fn bucket_of(h: &fg_core::Key) -> u32 {
    (u64::from_le_bytes(h.0[..8].try_into().unwrap()) % fg_protocol::BY_BUCKETS as u64) as u32
}

enum Reader {
    Log(Arc<LiveLog>),
    /// Already this call's rows, shaped.
    Pushed(Pushed),
    Query(SendableRecordBatchStream),
    Empty,
}

struct Pass {
    version: Option<u64>,
    /// Raw rows read from the source, selected rows handed out.
    raw: u64,
    selected: u64,
    complete: bool,
    reader: Option<Reader>,
    /// For DDP over a fixed version: raw rows in complete groups.
    raw_limit: Option<u64>,
    /// A pushed batch's source position: where `raw` stands after it.
    pushed_raw: Option<u64>,
    /// Rows of a query read ahead of the worker, in order (a feed that fetches blobs).
    ahead: VecDeque<Piece>,
    /// Rows handed out and the bytes of their blobs, which size the read-ahead.
    rows_out: u64,
    blob_bytes: u64,
}

/// Rows read ahead of the worker, and the fetch of their blobs once started.
struct Piece {
    rows: RecordBatch,
    fetch: Option<tokio::task::JoinHandle<()>>,
}

/// Rows a query's batch is cut into when the feed fetches their blobs ahead of the worker.
const PIECE_ROWS: usize = 256;
/// Bytes of blobs fetched ahead of a worker reading a stream, per pass, in at most
/// `AHEAD_ROWS` rows.
const AHEAD_BYTES: u64 = 256 << 20;
const AHEAD_ROWS: u64 = 8192;
/// The bytes of a row's blobs until a pass has handed out rows with blobs.
const ROW_BYTES: u64 = 1 << 20;

/// (parameter, pass number).
type PassKey = (String, u64);
/// (version read, rows handed out, reached the end).
type PassInfo = (Option<u64>, u64, bool);

pub(crate) struct CallFeed {
    ctx: Arc<Ctx>,
    params: Vec<Param>,
    select: Select,
    by: Option<String>,
    skipped: HashSet<String>,
    /// One lock per pass: a reader waiting for live rows blocks only its own pass.
    passes: std::sync::Mutex<HashMap<PassKey, Arc<tokio::sync::Mutex<Option<Pass>>>>>,
    /// Per pass, readable while the pass waits for rows.
    info: std::sync::Mutex<HashMap<PassKey, PassInfo>>,
    /// Raw rows each pass has read from its source.
    raw: std::sync::Mutex<HashMap<PassKey, u64>>,
    /// Set when the call is being replaced: every read, waiting or later, ends its pass.
    cancelled: tokio::sync::watch::Sender<bool>,
    /// The first pass's rows, when a shared reader sends them.
    pushed: std::sync::Mutex<Option<Pushed>>,
    /// The op whose worker reads the rows, when the feed fetches their blobs ahead of it.
    fetching: Option<String>,
}

impl CallFeed {
    pub fn new(
        ctx: Arc<Ctx>,
        params: Vec<Param>,
        select: Select,
        by: Option<String>,
        skipped: HashSet<String>,
    ) -> CallFeed {
        CallFeed {
            ctx,
            params,
            select,
            by,
            skipped,
            passes: Default::default(),
            info: Default::default(),
            raw: Default::default(),
            cancelled: tokio::sync::watch::Sender::new(false),
            pushed: Default::default(),
            fetching: None,
        }
    }

    /// Fetch the blobs of the rows that a worker of `op` reads into the disk cache, ahead of
    /// it: the rows of a query up to `AHEAD_BYTES` of blobs ahead, other rows as they are
    /// read. The worker then opens local files instead of one blob after another.
    pub fn fetching_blobs(mut self, op: &str) -> CallFeed {
        self.fetching = Some(op.to_string());
        self
    }

    /// Read the first pass from a shared reader instead of the source (one stream only).
    pub fn pushed(self, rows: Pushed) -> CallFeed {
        *self.pushed.lock().unwrap() = Some(rows);
        self
    }

    fn param(&self, name: &str) -> Result<&Param> {
        self.params
            .iter()
            .find(|p| p.name == name)
            .ok_or_else(|| Error::Worker(format!("{name:?} is not a stream parameter")))
    }

    /// What each pass of each parameter read, for `fg.calls.cursor`; `consumed` gives the
    /// rows the function had taken from the current pass of each parameter.
    pub async fn reads(
        &self,
        consumed: &[fg_graph::streaming::Position],
    ) -> Result<Vec<StreamRead>> {
        let summary: Vec<(String, u64, Option<u64>, u64, bool)> = {
            let info = self.info.lock().unwrap();
            let mut v: Vec<_> = info
                .iter()
                .map(|((n, k), (v, sel, c))| (n.clone(), *k, *v, *sel, *c))
                .collect();
            v.sort_by(|a, b| (&a.0, a.1).cmp(&(&b.0, b.1)));
            v
        };
        let mut out = Vec::new();
        for p in &self.params {
            let mut reads = Vec::new();
            for (_, k, version, selected, complete) in summary.iter().filter(|s| s.0 == p.name) {
                let version = match version {
                    Some(v) => *v,
                    None => self
                        .ctx
                        .latest_version(p.source.table())
                        .await?
                        .unwrap_or(0),
                };
                let rows = consumed
                    .iter()
                    .find(|c| c.param == p.name && c.pass == *k)
                    .map(|c| c.offset)
                    .unwrap_or(*selected);
                let order = match &p.source {
                    Source::Live { log, .. } if *k == 0 => log.order(),
                    _ => ReadOrder::Table,
                };
                reads.push(PassRead {
                    version,
                    rows,
                    complete: *complete && rows >= *selected,
                    order,
                });
            }
            out.push(StreamRead {
                param: p.name.clone(),
                table: p.source.table().to_string(),
                passes: reads,
            });
        }
        Ok(out)
    }

    /// Stream parameters whose first pass reads a live log of this job.
    pub fn live_logs(&self) -> Vec<(String, Arc<LiveLog>)> {
        self.params
            .iter()
            .filter_map(|p| match &p.source {
                Source::Live { log, .. } => Some((p.name.clone(), log.clone())),
                Source::Fixed { .. } => None,
            })
            .collect()
    }

    /// End every pass: a call blocked reading a live input returns, so it can be closed.
    pub fn cancel(&self) {
        self.cancelled.send_replace(true);
    }

    /// Whether edited rows are this call's: a `by=` bucket sees only rows whose key hashes
    /// to it (before or after the edit), every other call sees all rows.
    pub fn touches(&self, rows: &[RecordBatch]) -> bool {
        let Select::Bucket { index } = self.select else {
            return true;
        };
        let by = self.by.as_deref().unwrap_or_default();
        rows.iter().any(|b| {
            let (keys, _) = extract(b, by, &[]);
            hash_row_values(&[keys], b.num_rows())
                .iter()
                .any(|h| bucket_of(h) == index)
        })
    }

    /// Raw rows the first pass over `param` has read from its source so far.
    pub fn raw_read(&self, param: &str) -> u64 {
        let raw = self.raw.lock().unwrap();
        raw.get(&(param.to_string(), 0)).copied().unwrap_or(0)
    }

    /// Rows this call's selection takes from the first `raw` rows of `param`'s first pass,
    /// as it reads now: where a call reading that pass sees an edit at raw offset `raw`.
    pub async fn selected_before(&self, param: &str, raw: u64) -> Result<u64> {
        let p = self.param(param)?.clone();
        let mut st = self.open(&p, 0, false).await?;
        let mut selected = 0u64;
        while st.raw < raw {
            let start = st.raw;
            let Some((b, _)) = self.next_raw(&p, &mut st).await? else {
                break;
            };
            st.raw += b.num_rows() as u64;
            let b = b.slice(0, b.num_rows().min((raw - start) as usize));
            let mask = self.selection(start, &b, false)?;
            selected += mask.true_count() as u64;
        }
        Ok(selected)
    }

    /// For a position `offset` rows into a `store=False` input (`Kept::Nothing`): the
    /// `_cursor` entries of the last row read, which point at stored rows. Empty for any
    /// other input, before the first row, and for a selection (DDP, `by=`, skipped rows),
    /// where offsets in the call's rows are not offsets in the log.
    pub async fn upstream(&self, param: &str, offset: u64) -> Vec<CursorEntry> {
        let Ok(Param {
            source:
                Source::Live {
                    log,
                    kept: Kept::Nothing,
                    ..
                },
            ..
        }) = self.param(param)
        else {
            return Vec::new();
        };
        if offset == 0 || !matches!(self.select, Select::All) || !self.skipped.is_empty() {
            return Vec::new();
        }
        match log.read(offset - 1).await {
            Ok(Some(b)) => b
                .column_by_name("_cursor")
                .map(|c| super::stream::cursor_entries(c, 0))
                .unwrap_or_default(),
            _ => Vec::new(),
        }
    }

    /// The version each pass read, for the `_cursor` of yields.
    pub async fn pass_version(&self, param: &str, pass: u64) -> u64 {
        let info = self.info.lock().unwrap();
        info.get(&(param.to_string(), pass))
            .and_then(|i| i.0)
            .unwrap_or(0)
    }

    async fn open(&self, p: &Param, pass: u64, take_pushed: bool) -> Result<Pass> {
        let pushed = if pass == 0 && take_pushed {
            self.pushed.lock().unwrap().take()
        } else {
            None
        };
        let (version, reader) = match &p.source {
            _ if let Some(rows) = pushed => (None, Reader::Pushed(rows)),
            Source::Live { log, kept, .. } if pass == 0 || *kept != Kept::All => {
                (None, Reader::Log(log.clone()))
            }
            Source::Live { table, .. } => {
                // A later pass reads the committed rows: once the producer's are all in.
                self.ctx.wait_done(table).await?;
                let v = self.ctx.latest_version(table).await?.unwrap_or(0);
                (Some(v), self.query(table, v).await?)
            }
            Source::Fixed { table, version } => {
                (Some(*version), self.query(table, *version).await?)
            }
        };
        let raw_limit = match (self.select, version) {
            (Select::Rank { ranks, .. }, Some(v)) => {
                let mut n = self.count(p.source.table(), v).await?;
                if let Some(cap) = self.ctx.plan.cap(p.source.table()) {
                    n = n.min(cap);
                }
                Some(n / ranks as u64 * ranks as u64)
            }
            _ => None,
        };
        Ok(Pass {
            version,
            raw: 0,
            selected: 0,
            complete: false,
            reader: Some(reader),
            raw_limit,
            pushed_raw: None,
            ahead: VecDeque::new(),
            rows_out: 0,
            blob_bytes: 0,
        })
    }

    async fn query(&self, table: &str, version: u64) -> Result<Reader> {
        if version == 0 {
            return Ok(Reader::Empty);
        }
        let mut snap = Snapshot::default();
        snap.versions.insert(table.to_string(), version);
        if let Some(cap) = self.ctx.plan.cap(table) {
            snap.caps.insert(table.to_string(), cap);
        }
        snap.recipes = Some(
            self.ctx
                .plan
                .recipes
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
        );
        let sql = format!("SELECT *, _pos FROM {} ORDER BY _pos", quote_ident(table));
        Ok(Reader::Query(
            self.ctx.query(&sql, &Params::None, &snap).await?,
        ))
    }

    async fn count(&self, table: &str, version: u64) -> Result<u64> {
        if version == 0 {
            return Ok(0);
        }
        Ok(self
            .ctx
            .tables
            .at(table, version)
            .await?
            .count_rows(None)
            .await
            .map_err(Error::storage)? as u64)
    }

    /// The next raw batch of a pass, `None` at its end, with the fetch of its blobs if it
    /// was read ahead.
    async fn next_raw(
        &self,
        p: &Param,
        pass: &mut Pass,
    ) -> Result<Option<(RecordBatch, Option<tokio::task::JoinHandle<()>>)>> {
        loop {
            if pass.raw_limit.is_some_and(|l| pass.raw >= l) {
                return Ok(None);
            }
            let mut fetch = None;
            let batch = match pass.reader.as_mut().expect("open pass") {
                _ if let Some(piece) = pass.ahead.pop_front() => {
                    fetch = piece.fetch;
                    Some(piece.rows)
                }
                Reader::Query(_) if self.fetching.is_some() => {
                    if !self.read_query(p, pass).await? {
                        return Ok(None);
                    }
                    continue;
                }
                Reader::Empty => None,
                Reader::Pushed(rows) => rows.recv().await.map(|(raw, b)| {
                    pass.pushed_raw = Some(raw);
                    b
                }),
                Reader::Log(log) => {
                    if let Select::Rank { ranks, .. } = self.select {
                        // Only complete groups: every rank gets the same number of rows.
                        let group_end = (pass.raw / ranks as u64 + 1) * ranks as u64;
                        log.wait_beyond(group_end - 1).await;
                        let have = log.rows();
                        if have < group_end && log.is_closed() {
                            return Ok(None);
                        }
                        log.read(pass.raw).await?.map(|b| {
                            let usable = (have / ranks as u64 * ranks as u64 - pass.raw) as usize;
                            b.slice(0, b.num_rows().min(usable))
                        })
                    } else {
                        log.read(pass.raw).await?
                    }
                }
                Reader::Query(s) => match s.next().await {
                    Some(b) => Some(b.map_err(Error::sql)?),
                    None => None,
                },
            };
            let Some(mut b) = batch else { return Ok(None) };
            if let Some(l) = pass.raw_limit {
                let room = (l - pass.raw) as usize;
                b = b.slice(0, b.num_rows().min(room));
            }
            if b.num_rows() > 0 {
                return Ok(Some((b, fetch)));
            }
        }
    }

    /// Read the query's next batch into `ahead`, in pieces if the parameter's rows hold
    /// blobs; false at its end.
    async fn read_query(&self, p: &Param, pass: &mut Pass) -> Result<bool> {
        let Some(Reader::Query(s)) = pass.reader.as_mut() else {
            return Ok(false);
        };
        let Some(b) = s.next().await else {
            pass.reader = Some(Reader::Empty);
            return Ok(false);
        };
        let b = b.map_err(Error::sql)?;
        let piece = match has_blobs(&self.shape(p, &b.slice(0, 0))?) {
            true => PIECE_ROWS,
            false => b.num_rows().max(1),
        };
        for at in (0..b.num_rows()).step_by(piece) {
            pass.ahead.push_back(Piece {
                rows: b.slice(at, piece.min(b.num_rows() - at)),
                fetch: None,
            });
        }
        Ok(true)
    }

    /// Start fetching the blobs of the rows ahead of the worker, until those fetched or
    /// being fetched hold about `AHEAD_BYTES` (from the bytes per row handed out so far),
    /// reading more of the query when every row ahead is being fetched.
    async fn read_ahead(&self, op: &str, p: &Param, pass: &mut Pass) -> Result<()> {
        let row_bytes = match pass.blob_bytes {
            0 => ROW_BYTES,
            b => (b / pass.rows_out).max(1),
        };
        let budget = (AHEAD_BYTES / row_bytes).min(AHEAD_ROWS) as usize;
        let mut raw = pass.raw;
        let mut rows = 0;
        let mut i = 0;
        while rows < budget {
            if i == pass.ahead.len() && !self.read_query(p, pass).await? {
                break;
            }
            let piece = &mut pass.ahead[i];
            let n = piece.rows.num_rows();
            if piece.fetch.is_none() {
                let mask = self.selection(raw, &piece.rows, false)?;
                let selected = filter_record_batch(&piece.rows, &mask).map_err(Error::storage)?;
                piece.fetch = Some(self.spawn_fetch(op, &self.shape(p, &selected)?));
            }
            raw += n as u64;
            rows += n;
            i += 1;
        }
        Ok(())
    }

    /// Bytes of the blobs of `rows` in the disk cache.
    fn cached_bytes(&self, rows: &RecordBatch) -> u64 {
        let mut keys = Vec::new();
        fg_store::batch_blobs(rows, &mut keys);
        let blobs = self.ctx.tables.store().blobs();
        keys.iter()
            .filter_map(|k| std::fs::metadata(blobs.cached(&k.to_hex())?).ok())
            .map(|m| m.len())
            .sum()
    }

    fn spawn_fetch(&self, op: &str, rows: &RecordBatch) -> tokio::task::JoinHandle<()> {
        let mut keys = Vec::new();
        fg_store::batch_blobs(rows, &mut keys);
        let hashes: Vec<String> = keys.iter().map(|k| k.to_hex()).collect();
        let (ctx, op) = (self.ctx.clone(), op.to_string());
        tokio::spawn(async move {
            if hashes.is_empty() {
                return;
            }
            let blobs = ctx.tables.store().blobs();
            if let Err(e) = ctx.workers.fetch_blobs(&op, blobs, &hashes).await {
                tracing::debug!("fetching blobs ahead of {op}: {e}");
            }
        })
    }

    fn selection(&self, raw_start: u64, b: &RecordBatch, pushed: bool) -> Result<BooleanArray> {
        let n = b.num_rows();
        let ids = strings(b, "_id");
        let mut keep: Vec<bool> = ids
            .iter()
            .map(|id| id.as_ref().is_none_or(|i| !self.skipped.contains(i)))
            .collect();
        match self.select {
            Select::All => {}
            Select::Rank { rank, ranks } => {
                for (i, k) in keep.iter_mut().enumerate() {
                    *k &= (raw_start + i as u64) % ranks as u64 == rank as u64;
                }
            }
            Select::Bucket { .. } if pushed => {}
            Select::Bucket { index, .. } => {
                let by = self.by.as_deref().unwrap_or_default();
                let (keys, _) = extract(b, by, &[]);
                let hashes = hash_row_values(&[keys], n);
                for (k, h) in keep.iter_mut().zip(hashes) {
                    *k &= bucket_of(&h) == index;
                }
            }
        }
        Ok(BooleanArray::from(keep))
    }

    /// The columns a stream parameter delivers: `_id` plus the user columns, or `_id` plus
    /// `value` for a Column.
    fn shape(&self, p: &Param, b: &RecordBatch) -> Result<RecordBatch> {
        let id = b
            .column_by_name("_id")
            .cloned()
            .ok_or_else(|| Error::Storage("stream rows without _id".into()))?;
        if let Some((column, fields)) = &p.column {
            let (values, meta) = extract(b, column, fields);
            let schema = arrow::datatypes::Schema::new(vec![
                arrow::datatypes::Field::new("_id", arrow::datatypes::DataType::Utf8, true),
                arrow::datatypes::Field::new("value", values.data_type().clone(), true)
                    .with_metadata(meta),
            ]);
            return RecordBatch::try_new(Arc::new(schema), vec![id, values])
                .map_err(Error::storage);
        }
        let keep: Vec<usize> = (0..b.num_columns())
            .filter(|i| {
                let n = b.schema().field(*i).name().clone();
                n == "_id" || crate::execution::util::is_user_column(&n)
            })
            .collect();
        b.project(&keep).map_err(Error::storage)
    }
}

fn has_blobs(b: &RecordBatch) -> bool {
    b.schema()
        .fields()
        .iter()
        .any(|f| fg_store::has_blob_fields(f))
}

fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

impl StreamFeed for CallFeed {
    fn read(
        &self,
        param: &str,
        pass: u64,
        offset: u64,
    ) -> BoxFuture<'_, Result<Option<RecordBatch>>> {
        let param = param.to_string();
        Box::pin(async move {
            let mut cancelled = self.cancelled.subscribe();
            tokio::select! {
                r = self.read_inner(&param, pass, offset) => r,
                _ = cancelled.wait_for(|c| *c) => Ok(None),
            }
        })
    }
}

impl CallFeed {
    async fn read_inner(&self, param: &str, pass: u64, offset: u64) -> Result<Option<RecordBatch>> {
        let param = param.to_string();
        let p = self.param(&param)?.clone();
        let key = (param.clone(), pass);
        let slot = self
            .passes
            .lock()
            .unwrap()
            .entry(key.clone())
            .or_default()
            .clone();
        let mut slot = slot.lock().await;
        if slot.is_none() {
            *slot = Some(self.open(&p, pass, true).await?);
        }
        let st = slot.as_mut().unwrap();
        let r = self.read_pass(&p, pass, offset, st).await;
        self.raw.lock().unwrap().insert(key.clone(), st.raw);
        self.info
            .lock()
            .unwrap()
            .insert(key, (st.version, st.selected, st.complete));
        r
    }

    async fn read_pass(
        &self,
        p: &Param,
        pass: u64,
        offset: u64,
        st: &mut Pass,
    ) -> Result<Option<RecordBatch>> {
        {
            if offset < st.selected {
                // A resumed or repeated read: start the pass over and skip.
                let version = st.version;
                let mut fresh = self.open(p, pass, false).await?;
                if version.is_some() {
                    fresh.version = version;
                }
                *st = fresh;
            }
            loop {
                let raw_start = st.raw;
                let Some((b, fetch)) = self.next_raw(p, st).await? else {
                    st.complete = true;
                    return Ok(None);
                };
                st.raw = st.pushed_raw.take().unwrap_or(st.raw + b.num_rows() as u64);
                let pushed = matches!(st.reader, Some(Reader::Pushed(_)));
                let mask = self.selection(raw_start, &b, pushed)?;
                let b = filter_record_batch(&b, &mask).map_err(Error::storage)?;
                if b.num_rows() == 0 {
                    continue;
                }
                let before = st.selected;
                st.selected += b.num_rows() as u64;
                if st.selected <= offset {
                    continue;
                }
                let skip = offset.saturating_sub(before) as usize;
                let b = self.shape(p, &b.slice(skip, b.num_rows() - skip))?;
                if let Some(op) = &self.fetching
                    && has_blobs(&b)
                {
                    let fetch = match fetch {
                        Some(f) => f,
                        None => self.spawn_fetch(op, &b),
                    };
                    self.read_ahead(op, p, st).await?;
                    let _ = fetch.await;
                    st.rows_out += b.num_rows() as u64;
                    st.blob_bytes += self.cached_bytes(&b);
                }
                return Ok(Some(b));
            }
        }
    }
}

/// `_id` and content hash of each row of a pass, for comparing two versions of an input.
pub(crate) fn digests(b: &RecordBatch) -> Vec<(Option<String>, fg_core::Key)> {
    let ids = strings(b, "_id");
    let cols: Vec<_> = (0..b.num_columns())
        .filter(|i| b.schema().field(*i).name() != "_id")
        .map(|i| b.column(i).clone())
        .collect();
    let hashes = hash_row_values(&cols, b.num_rows());
    ids.into_iter().zip(hashes).collect()
}

/// Rows `[0, limit)` of a parameter as the call saw them, read again through a fresh feed.
pub(crate) async fn prefix(
    feed: &CallFeed,
    param: &str,
    limit: u64,
) -> Result<Vec<(Option<String>, fg_core::Key)>> {
    let mut out = Vec::new();
    while (out.len() as u64) < limit {
        let Some(b) = feed.read(param, 0, out.len() as u64).await? else {
            break;
        };
        let take = ((limit - out.len() as u64) as usize).min(b.num_rows());
        out.extend(digests(&b.slice(0, take)));
    }
    Ok(out)
}
