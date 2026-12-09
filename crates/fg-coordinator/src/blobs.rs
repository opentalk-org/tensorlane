//! Pure Value-Edge 3-tier blob helpers for coordinator (`blobs/<hex>/<id:016x>.pack`, `blobs/<hash>.blob`),
//! matching `fg-node/src/blobs.rs` byte-for-byte.

use bytes::Bytes;
use fg_model::edge::{BlobDesc, blob_standalone_path};
use fg_model::formats::Span;
use fg_model::ids::{Domain, FileId, Key};
use fg_model::wire::PackFile;
use fg_model::{Error, Result};
use fg_store::objstore::{Sink, Store};
use fg_store::store::{blob_hash, blob_pack_path, read_heavy_blob_range};
use object_store::path::Path;
use std::collections::BTreeMap;
use std::ops::Range;

#[derive(Clone, Debug)]
pub(crate) struct PackRun {
    pub(crate) path: Path,
    pub(crate) tail: Range<u64>,
}

pub(crate) fn hash(bytes: &[u8]) -> String {
    blob_hash(bytes)
}

pub(crate) fn key(hash: &str) -> Result<Key> {
    if hash.len() == 64 && hash.bytes().all(|b| b.is_ascii_hexdigit()) {
        let mut raw = [0u8; 16];
        for (i, slot) in raw.iter_mut().enumerate() {
            *slot = u8::from_str_radix(&hash[i * 2..i * 2 + 2], 16)
                .map_err(|_| Error::Invalid(format!("blob hash {hash:?}")))?;
        }
        return Ok(Key(raw));
    }
    Ok(Key::derive(Domain::Cell, &[hash.as_bytes()]))
}

pub(crate) fn run(p: &PackFile) -> PackRun {
    PackRun { path: Path::from(blob_pack_path(p.id.0)), tail: p.tail.clone() }
}

type PackIndex = BTreeMap<Key, (u64, u64, u64)>;

fn encode_pack_tail(index: &PackIndex) -> Result<Vec<u8>> {
    let mut tail = serde_json::to_vec(index).map_err(|e| Error::Failed(e.to_string()))?;
    let n = u32::try_from(tail.len()).map_err(|_| Error::Invalid("pack tail > 4G".into()))?;
    tail.extend_from_slice(&n.to_le_bytes());
    Ok(tail)
}

pub(crate) struct PackWriter {
    id: FileId,
    buf: Vec<u8>,
    index: PackIndex,
}

impl PackWriter {
    pub(crate) fn new(id: FileId) -> Self {
        Self { id, buf: Vec::new(), index: BTreeMap::new() }
    }

    pub(crate) fn len(&self) -> usize {
        self.buf.len()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }

    pub(crate) fn push(&mut self, key: Key, bytes: Bytes) -> Option<Bytes> {
        if !self.buf.is_empty() && self.buf.len() + bytes.len() > (64 << 20) {
            return Some(bytes);
        }
        let (off, len) = (self.buf.len() as u64, bytes.len() as u64);
        self.buf.extend_from_slice(&bytes);
        self.index.insert(key, (self.id.0, off, len));
        None
    }

    pub(crate) async fn finish(mut self, store: &Store) -> Result<PackFile> {
        let data_len = self.buf.len() as u64;
        self.buf.extend_from_slice(&encode_pack_tail(&self.index)?);
        let size = self.buf.len() as u64;
        let path = Path::from(blob_pack_path(self.id.0));
        store.put(&path, Bytes::from(self.buf)).await?;
        Ok(PackFile { id: self.id, size, tail: data_len..size })
    }
}

pub(crate) struct StreamPack {
    id: FileId,
    key: Key,
    sink: Sink,
}

impl StreamPack {
    pub(crate) fn new(store: &Store, id: FileId, hash: String) -> Result<Self> {
        let key = key(&hash)?;
        let sink = store.sink(Path::from(blob_pack_path(id.0)));
        Ok(Self { id, key, sink })
    }

    pub(crate) async fn push(&mut self, bytes: Bytes) -> Result<()> {
        self.sink.write_bytes(bytes).await
    }

    pub(crate) async fn finish(mut self, _store: &Store) -> Result<(PackFile, Span)> {
        let len = self.sink.len();
        let idx: PackIndex = BTreeMap::from([(self.key, (self.id.0, 0, len))]);
        self.sink.write(&encode_pack_tail(&idx)?).await?;
        let size = self.sink.finish().await?;
        Ok((PackFile { id: self.id, size, tail: len..size }, Span { pack: self.id, off: 0, len }))
    }
}

pub(crate) async fn read(store: &Store, span: Span, range: Range<u64>) -> Result<Bytes> {
    read_with_key(store, None, span, range).await
}

#[allow(dead_code)]
pub(crate) async fn read_with_key(
    store: &Store,
    key: Option<Key>,
    span: Span,
    range: Range<u64>,
) -> Result<Bytes> {
    let r = range.start.min(span.len)..range.end.min(span.len);
    if r.is_empty() {
        return Ok(Bytes::new());
    }
    if span.pack.0 == 0 {
        let key = key.ok_or_else(|| Error::NotFound("standalone blob requires key".into()))?;
        return store.get(&Path::from(blob_standalone_path(key)), r).await;
    }
    if span.off + span.len <= u32::MAX as u64 {
        let desc = BlobDesc::packed(key.unwrap_or_default(), span.pack.0, span.off as u32, span.len as u32);
        return Ok(Bytes::from(read_heavy_blob_range(store, None, &desc, r).await?));
    }
    let path = Path::from(blob_pack_path(span.pack.0));
    store.get(&path, span.off + r.start..span.off + r.end).await
}

pub(crate) async fn locate(store: &Store, runs: &[PackRun], keys: &[Key]) -> Result<Vec<Option<Span>>> {
    let mut out = vec![None; keys.len()];
    for run in runs.iter().rev() {
        if run.tail.end.saturating_sub(run.tail.start) < 4 || out.iter().all(Option::is_some) {
            continue;
        }
        let Ok(raw) = store.get(&run.path, run.tail.clone()).await else { continue };
        let body = if raw.len() >= 4 { &raw[..raw.len() - 4] } else { &raw[..] };
        let Ok(idx) = serde_json::from_slice::<PackIndex>(body) else { continue };
        for (i, k) in keys.iter().enumerate() {
            if out[i].is_none()
                && let Some(&(pid, off, len)) = idx.get(k)
            {
                out[i] = Some(Span { pack: FileId(pid), off, len });
            }
        }
    }
    for (i, k) in keys.iter().enumerate() {
        if out[i].is_none()
            && let Some(len) = store.head(&Path::from(blob_standalone_path(*k))).await?
        {
            out[i] = Some(Span { pack: FileId(0), off: 0, len });
        }
    }
    Ok(out)
}

pub(crate) struct VeTable {
    pub(crate) schema: arrow_schema::SchemaRef,
    pub(crate) stream: std::sync::Arc<crate::sql_tbl::LazyVeStream>,
    pub(crate) meta: Option<(crate::catalog::Catalog, fg_model::ids::TableId, u64)>,
}

impl std::fmt::Debug for VeTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VeTable").field("schema", &self.schema).finish()
    }
}

#[derive(Debug)]
struct FilteredStream {
    schema: arrow_schema::SchemaRef,
    inner: std::sync::Arc<dyn lance::deps::datafusion::physical_plan::streaming::PartitionStream>,
    eqs: Vec<(String, lance::deps::datafusion::scalar::ScalarValue)>,
}

impl lance::deps::datafusion::physical_plan::streaming::PartitionStream for FilteredStream {
    fn schema(&self) -> &arrow_schema::SchemaRef {
        &self.schema
    }
    fn execute(
        &self,
        ctx: std::sync::Arc<lance::deps::datafusion::execution::TaskContext>,
    ) -> lance::deps::datafusion::physical_plan::SendableRecordBatchStream {
        use futures::StreamExt;
        use lance::deps::datafusion::{
            arrow::compute::filter_record_batch, error::DataFusionError,
            physical_plan::stream::RecordBatchStreamAdapter,
        };
        let eqs = self.eqs.clone();
        let s = self.inner.execute(ctx).filter_map(move |res| {
            let eqs = eqs.clone();
            async move {
                let mut b = match res {
                    Ok(b) => b,
                    Err(e) => return Some(Err(e)),
                };
                for (col, lit) in &eqs {
                    let Some(arr) = b.column_by_name(col) else { continue };
                    let Ok(rhs) = lit.to_array_of_size(b.num_rows()) else { continue };
                    let Ok(mask) = lance::deps::datafusion::arrow::compute::kernels::cmp::eq(arr, &rhs)
                    else {
                        continue;
                    };
                    match filter_record_batch(&b, &mask) {
                        Ok(nb) => b = nb,
                        Err(e) => return Some(Err(DataFusionError::ArrowError(Box::new(e), None))),
                    }
                }
                (b.num_rows() > 0).then_some(Ok(b))
            }
        });
        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), s))
    }
}

#[async_trait::async_trait]
impl lance::deps::datafusion::catalog::TableProvider for VeTable {
    fn schema(&self) -> arrow_schema::SchemaRef {
        self.schema.clone()
    }
    fn table_type(&self) -> lance::deps::datafusion::datasource::TableType {
        lance::deps::datafusion::datasource::TableType::Base
    }
    fn supports_filters_pushdown(
        &self,
        filters: &[&lance::deps::datafusion::prelude::Expr],
    ) -> lance::deps::datafusion::error::Result<
        Vec<lance::deps::datafusion::logical_expr::TableProviderFilterPushDown>,
    > {
        Ok(vec![lance::deps::datafusion::logical_expr::TableProviderFilterPushDown::Inexact; filters.len()])
    }
    async fn scan(
        &self,
        state: &dyn lance::deps::datafusion::catalog::Session,
        projection: Option<&Vec<usize>>,
        filters: &[lance::deps::datafusion::prelude::Expr],
        limit: Option<usize>,
    ) -> lance::deps::datafusion::error::Result<
        std::sync::Arc<dyn lance::deps::datafusion::physical_plan::ExecutionPlan>,
    > {
        use lance::deps::datafusion::{
            catalog::streaming::StreamingTable,
            logical_expr::{BinaryExpr, Expr, Operator},
        };
        if projection.is_some_and(Vec::is_empty)
            && filters.is_empty()
            && let Some((cat, t, v)) = &self.meta
            && let Some(cnt) = fast_live_count(cat, *t, *v).await
        {
            let empty_sc = std::sync::Arc::new(arrow_schema::Schema::empty());
            let opts = arrow_array::RecordBatchOptions::new().with_row_count(Some(cnt));
            if let Ok(b) = arrow_array::RecordBatch::try_new_with_options(empty_sc.clone(), vec![], &opts) {
                let st: std::sync::Arc<
                    dyn lance::deps::datafusion::physical_plan::streaming::PartitionStream,
                > = std::sync::Arc::new(crate::sql_tbl::BatchStream(empty_sc.clone(), vec![b]));
                return StreamingTable::try_new(empty_sc, vec![st])?
                    .scan(state, Some(&vec![]), &[], limit)
                    .await;
            }
        }
        let (mut eqs, mut zone_preds) = (Vec::new(), Vec::new());
        for f in filters {
            if let Expr::BinaryExpr(BinaryExpr { left, op, right }) = f {
                let to_f64 = |v: &lance::deps::datafusion::scalar::ScalarValue| match v {
                    lance::deps::datafusion::scalar::ScalarValue::Int64(Some(n)) => Some(*n as f64),
                    lance::deps::datafusion::scalar::ScalarValue::Int32(Some(n)) => Some(*n as f64),
                    lance::deps::datafusion::scalar::ScalarValue::UInt64(Some(n)) => Some(*n as f64),
                    lance::deps::datafusion::scalar::ScalarValue::Float64(Some(n)) if n.is_finite() => {
                        Some(*n)
                    }
                    lance::deps::datafusion::scalar::ScalarValue::Float32(Some(n)) if n.is_finite() => {
                        Some(*n as f64)
                    }
                    _ => None,
                };
                let (col, lit, flipped) = match (left.as_ref(), right.as_ref()) {
                    (Expr::Column(c), Expr::Literal(v, _)) => (c.name.clone(), v, false),
                    (Expr::Literal(v, _), Expr::Column(c)) => (c.name.clone(), v, true),
                    _ => continue,
                };
                if *op == Operator::Eq {
                    eqs.push((col.clone(), lit.clone()));
                }
                let code = match (*op, flipped) {
                    (Operator::Eq, _) => Some(0u8),
                    (Operator::Gt, false) | (Operator::Lt, true) => Some(1),
                    (Operator::GtEq, false) | (Operator::LtEq, true) => Some(2),
                    (Operator::Lt, false) | (Operator::Gt, true) => Some(3),
                    (Operator::LtEq, false) | (Operator::GtEq, true) => Some(4),
                    _ => None,
                };
                if let (Some(c), Some(n)) = (code, to_f64(lit)) {
                    zone_preds.push((col, c, n));
                }
            }
        }
        let base: std::sync::Arc<dyn lance::deps::datafusion::physical_plan::streaming::PartitionStream> =
            if zone_preds.is_empty() { self.stream.clone() } else { self.stream.with_preds(zone_preds) };
        let st = if eqs.is_empty() {
            base
        } else {
            std::sync::Arc::new(FilteredStream { schema: self.schema.clone(), inner: base, eqs })
        };
        StreamingTable::try_new(self.schema.clone(), vec![st])?.scan(state, projection, &[], limit).await
    }
}

async fn fast_live_count(cat: &crate::catalog::Catalog, t: fg_model::ids::TableId, v: u64) -> Option<usize> {
    let v = (cat.head(t).await.ok().flatten() == Some(v)).then_some(v)?;
    let files = cat.files(t, v).await.ok()?;
    let frags: Vec<_> = files.iter().filter(|f| f.column_name.is_none()).collect();
    if frags.iter().any(|f| f.extra.contains("ext_parquet")) {
        return None;
    }
    let total: u64 = frags.iter().map(|f| f.rows).sum();
    let sgs = cat.ve().source_groups(&format!("t{}", t.0)).await.ok()?;
    let del: u64 = sgs
        .iter()
        .filter(|sg| frags.iter().any(|f| f.id.0 == sg.seq))
        .map(|sg| match &sg.del_bitmap {
            fg_model::edge::DelBitmap::Empty => 0,
            fg_model::edge::DelBitmap::Inline(v) => v.len() as u64,
            fg_model::edge::DelBitmap::Spilled { count, .. } => *count as u64,
        })
        .sum();
    Some(total.saturating_sub(del) as usize)
}

/// O(1) supergroup completion check via `supergroup_done_batch` (1 catalog query).
pub(crate) async fn ve_supergroup_all_done(
    cat: &crate::catalog::Catalog,
    table: fg_model::ids::TableId,
    op_keys: &[fg_model::ids::Key],
) -> bool {
    use fg_model::ids::{Domain, Key};
    let Ok(sgs) = cat.ve().source_groups(&format!("t{}", table.0)).await else { return false };
    if op_keys.is_empty() || sgs.is_empty() {
        return false;
    }
    let (km, mask, sz) = (
        cat.ve().keep_map().await.unwrap_or_default(),
        fg_logic::value_edge::all_mask(),
        fg_model::edge::SUPERGROUP_SIZE,
    );
    let gk: Vec<_> = sgs.iter().map(|g| g.group).collect();
    let chunks: Vec<_> = gk
        .chunks(sz)
        .map(|ch| {
            let sg = if ch.len() == sz {
                fg_logic::value_edge::supergroup_hash(ch)
            } else {
                Key::derive(Domain::Supergroup, &[b"tail", &ch[0].0])
            };
            (sg, ch.len())
        })
        .collect();
    let (mut req, mut lens) = (Vec::new(), Vec::new());
    for &k in op_keys {
        let tdk = Key::derive(Domain::Edge, &[&table.0.to_le_bytes(), &km.canon_fn(k).0]);
        chunks.iter().for_each(|&(sg, len)| (req.push((sg, tdk, mask, 0u64)), lens.push(len)).1);
    }
    cat.ve()
        .supergroup_done_batch(&req)
        .await
        .is_ok_and(|d| d.into_iter().zip(lens).all(|(b, l)| b.is_complete(l)))
}

pub(crate) fn after(
    w: std::sync::Weak<crate::Shared>,
    other: fg_model::ids::JobId,
    job: fg_model::ids::JobId,
    run: fg_model::rpc::Submit,
) -> futures::future::BoxFuture<'static, ()> {
    Box::pin(async move {
        let held = |s: &crate::Shared| s.claims.lock().unwrap().values().any(|c| c.0 == other);
        while let Some(s) = w.upgrade().filter(|s| held(s) && !s.following().contains(&other)) {
            if let Ok(None) = tokio::time::timeout(s.config.commit_interval, s.jobs.wait(other)).await {
                tokio::time::sleep(s.config.commit_interval).await;
            }
        }
        if let Some(s) = w.upgrade()
            && let Err(e) = s.submit(Some(job), &run).await
        {
            s.settle_job(job, fg_model::record::JobState::Failed, Some(e.to_string()), Ok(()));
        }
    })
}
