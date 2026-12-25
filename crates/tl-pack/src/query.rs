//! A query node receives only generation-pinned reads for its selected roots.
//! Everything here is plain assignment data and the receiver's own state. The
//! owner keeps what it approved, and how it may partition, beside the grants.
pub(crate) mod budget;
mod columns;
pub(crate) mod media;
mod metadata;
pub(crate) mod pages;
use crate::{ReadGrant, overlay};
use arrow_array::RecordBatch;
pub(crate) use budget::InspectionBudget;
use futures::{
    StreamExt, TryStreamExt,
    stream::{self, BoxStream},
};
pub(crate) use media::Observed;
pub(crate) use pages::Pager;
use serde::{Deserialize, Serialize};
use tl_catalog::TableRoot;
use tl_core::{Error, Hash, Map, Result, invalid};
use tl_work::Scan;

/// Granted blocks a scan decodes concurrently. Bounds decoded memory to a
/// few blocks of at most 2048 rows while hiding storage latency.
const BLOCKS_IN_FLIGHT: usize = 8;
/// Signed reads for the roots of one assignment.
#[derive(Default, Serialize, Deserialize)]
pub struct QueryGrants {
    #[serde(default)]
    pub media: bool,
    pub blocks: Map<Hash, Vec<GrantBlock>>,
    /// Signed windows over adjacent granted extents, by id.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub windows: Map<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub range: Option<(usize, usize)>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shuffle: Option<(Hash, usize)>,
    pub metadata: Map<Hash, (u64, u64)>,
    /// The holder's own copy of the assigned catalog file.
    #[serde(skip)]
    pack: Option<std::sync::Arc<std::fs::File>>,
    pub budget: Option<InspectionBudget>,
    /// Roots granted page by page: the next block to request and the end.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub pages: Map<Hash, std::ops::Range<u64>>,
    /// The holder's source of later pages.
    #[serde(skip)]
    pager: Option<Pager>,
}

#[derive(Clone, Serialize, Deserialize)]
/// One granted block of a root: its signed column reads and row identities.
pub struct GrantBlock {
    /// The planner's bounds of integer columns. Never leaves the owner.
    #[serde(skip)]
    pub ranges: Map<usize, (i64, i64)>,
    /// Every granted column decodes to at most 16 bytes per row. Lance can
    /// dictionary-encode strings, so stored bytes never bound variable widths.
    #[serde(skip)]
    pub fixed: bool,
    pub start: u64,
    pub rows: usize,
    pub width: usize,
    pub namespace: tl_graph::LineageId,
    pub positions: Option<Vec<u64>>,
    pub ids: Option<Vec<tl_columns::RowId>>,
    /// Sparse identities left out of this grant: `_id` must not render.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub omitted: bool,
    pub columns: Map<usize, Vec<ReadGrant>>,
    #[serde(
        default,
        skip_serializing_if = "Map::is_empty",
        serialize_with = "crate::overlay::serialize_overlay",
        deserialize_with = "crate::overlay::deserialize_overlay"
    )]
    pub slices: crate::overlay::OverlayColumns,
}

impl QueryGrants {
    pub fn new(blocks: Map<Hash, Vec<GrantBlock>>) -> Self {
        Self { blocks, ..Self::default() }
    }

    pub fn contains(&self, root: &str) -> bool {
        self.blocks.contains_key(root)
    }

    pub fn shuffle(&self) -> Option<&(Hash, usize)> {
        self.shuffle.as_ref()
    }

    pub fn stream_boundaries(&self) -> (bool, bool) {
        self.range.map_or((true, true), |(i, n)| (i == 0, i.checked_add(1) == Some(n)))
    }

    /// The whole scan of an assigned input, stored descriptors included.
    pub fn assigned(&self, scan: Scan<'_>) -> BoxStream<'static, Result<RecordBatch>> {
        self.decode(scan, true, |grant| async move { grant.download().await })
    }

    /// The scan of a query. A media grant records in `observed` every
    /// descriptor its projected input holds.
    pub fn scan(&self, scan: Scan<'_>, observed: &Observed) -> BoxStream<'static, Result<RecordBatch>> {
        if self.media {
            return observed.record(self.assigned(scan));
        }
        self.decode(scan, false, |grant| async move { grant.download().await })
    }

    /// Reads one root through `read`. Stored descriptors reach only a caller
    /// trusted to resolve them.
    pub fn decode<F: Future<Output = Result<bytes::Bytes>> + Send + 'static>(
        &self,
        scan: Scan<'_>,
        descriptors: bool,
        read: impl Fn(ReadGrant) -> F + Clone + Send + 'static,
    ) -> BoxStream<'static, Result<RecordBatch>> {
        if let Some(&range) = self.metadata.get(scan.root) {
            return self.catalog_rows(range, scan.projection);
        }
        let Some(blocks) = self.block_stream(scan.root) else {
            return stream::once(async { Err(Error::PermissionDenied("unknown query root".into())) }).boxed();
        };
        let schema = scan.schema.clone();
        let projection = scan.projection.to_vec();
        let budget = self.budget.clone();
        blocks
            .map(move |block| {
                let read = read.clone();
                let budget = budget.clone();
                let schema = schema.clone();
                let projection = projection.clone();
                Detached::spawn(async move {
                    let GrantBlock {
                        rows,
                        width,
                        columns,
                        positions,
                        start,
                        ids,
                        omitted,
                        namespace,
                        slices,
                        ..
                    } = block?;
                    if omitted && projection.contains(&(width + 1)) {
                        return Err(invalid("this query's grant omits row identities"));
                    }
                    if rows == 0
                        || rows > TableRoot::BLOCK_ROWS
                        || start.checked_add(rows as u64).is_none()
                        || width > schema.len()
                        || projection.iter().any(|&i| i >= schema.len())
                        || positions.as_ref().is_some_and(|p| p.len() != rows)
                        || ids.as_ref().is_some_and(|p| p.len() != rows)
                    {
                        return Err(invalid("invalid assignment shape"));
                    }
                    if let Some(b) = &budget {
                        b.charge(128 + rows as u64 * 24)?;
                    }
                    if projection.is_empty() {
                        return tl_columns::count_batch(rows);
                    }
                    // A block's columns are separate ranges: fetch them together.
                    let mut arrays = futures::future::try_join_all(
                        projection.iter().filter(|&&i| i < width).map(|&index| {
                            columns::read(
                                &columns,
                                slices.get(&index),
                                index,
                                rows,
                                budget.as_ref(),
                                read.clone(),
                            )
                        }),
                    )
                    .await?;
                    for array in &arrays {
                        if array.len() != rows
                            || (!descriptors && tl_columns::visible_blobs(array).next().is_some())
                        {
                            return Err(invalid("unsupported remote block or blob descriptor"));
                        }
                    }
                    if arrays.len() != projection.len() {
                        let positions = positions.unwrap_or_else(|| (start..start + rows as u64).collect());
                        let ids = projection.contains(&(width + 1)).then(|| {
                            tl_columns::render_ids(
                                ids.unwrap_or_else(|| tl_columns::dense_ids(&namespace, &positions)),
                            )
                        });
                        tl_columns::append_metadata(width, &positions, ids, &projection, &mut arrays)?;
                    }
                    tl_columns::project_batch(&schema, &projection, arrays)
                })
            })
            // Each block is at least one round trip to storage: keep several
            // in flight and deliver them in order. Each read runs as its own
            // task: transfers hold shared request slots, and a read parked in
            // an unpolled stream would keep its slot while the consumer waits
            // on an upload that needs one (deadlocked parity B1h).
            .buffered(BLOCKS_IN_FLIGHT)
            .boxed()
    }
}

/// A spawned task that is aborted when its handle is dropped, so a dropped
/// scan stops its reads.
struct Detached<T>(tokio::task::JoinHandle<Result<T>>);

impl<T: Send + 'static> Detached<T> {
    fn spawn(task: impl Future<Output = Result<T>> + Send + 'static) -> Self {
        Self(tokio::spawn(task))
    }
}

impl<T> Future for Detached<T> {
    type Output = Result<T>;
    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<T>> {
        std::pin::Pin::new(&mut self.0).poll(cx).map(|done| done.map_err(tl_core::runtime)?)
    }
}

impl<T> Drop for Detached<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}
