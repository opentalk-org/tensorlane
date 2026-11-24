//! Table order over fragments (design §3.3, §8). Every write stores a fragment's rows sorted
//! by `_pos`, so a version's rows in table order are its fragments sorted by their first
//! live `_pos`, merged where their `_pos` ranges overlap: rows an upsert replaced (deleted,
//! then appended with their `_pos`) and every commit of a `by=` output, which spans its
//! buckets. The fragments split into chains, each a run of fragments that follow each other
//! without overlap; a read merges its chains by `_pos`, and a version of one chain in the
//! manifest's order is read as Lance orders it. Compaction merges chains (`merges`), so
//! there are few.
//!
//! `_pos` is `list<int64>`, so no zone map holds it: the first and last live row of each
//! fragment are read once and kept while its rows and deletions stay the same.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex};

use arrow::array::{Array, AsArray, RecordBatch};
use arrow::datatypes::{Schema, SchemaRef, UInt64Type};
use fg_core::{Error, Result};
use futures::stream::BoxStream;
use futures::{StreamExt, TryStreamExt};
use lance::Dataset;
use lance::dataset::WriteParams;
use lance::dataset::index::DatasetIndexRemapperOptions;
use lance::dataset::optimize::{
    CompactionMetrics, IndexRemapper, IndexRemapperOptions, RemappedIndex, RewriteResult,
};
use lance::dataset::transaction::Operation;
use lance::deps::datafusion::error::DataFusionError;
use lance::deps::datafusion::execution::SendableRecordBatchStream;
use lance::deps::datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use lance::table::format::Fragment;
use lance_core::utils::row_addr_remap::RowAddrRemap;
use roaring::RoaringTreemap;

const ROW_ADDR: &str = "_rowaddr";

/// Fragments whose `_pos` range is kept, at most; past it the cache starts again.
const KEPT: usize = 1 << 18;

/// A fragment's rows: its first data file (named by a UUID) and its deletion file.
type Key = (String, Option<(u64, u64)>);

/// The `_pos` of a fragment's first and last live row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Span {
    pub first: Vec<i64>,
    pub last: Vec<i64>,
}

static SPANS: LazyLock<Mutex<HashMap<Key, Span>>> = LazyLock::new(|| Mutex::new(HashMap::new()));

fn key(f: &Fragment) -> Option<Key> {
    let file = f.files.first()?;
    Some((
        file.path.clone(),
        f.deletion_file.as_ref().map(|d| (d.read_version, d.id)),
    ))
}

/// Fragments whose span is read at once.
const SPAN_READS: usize = 32;

/// The span of each fragment of `frags` with rows, in their order; `None` for a dataset
/// without `_pos`.
pub(crate) async fn spans(
    ds: &Dataset,
    frags: &[Fragment],
) -> Result<Option<Vec<(Fragment, Span)>>> {
    let Some(pos) = ds.schema().project(&["_pos"]).ok() else {
        return Ok(None);
    };
    let (ds, pos) = (Arc::new(ds.clone()), Arc::new(pos));
    let reads = frags.iter().cloned().map(|meta| {
        let (ds, pos) = (ds.clone(), pos.clone());
        async move { span(ds, &meta, &pos).await }
    });
    let spans: Vec<Option<Span>> = futures::stream::iter(reads)
        .buffered(SPAN_READS)
        .try_collect()
        .await?;
    Ok(Some(
        frags
            .iter()
            .zip(spans)
            .filter_map(|(f, s)| s.map(|s| (f.clone(), s)))
            .collect(),
    ))
}

/// `meta`'s span; `None` without rows.
async fn span(
    ds: Arc<Dataset>,
    meta: &Fragment,
    pos: &lance::datatypes::Schema,
) -> Result<Option<Span>> {
    let k = key(meta);
    if let Some(k) = &k
        && let Some(span) = SPANS.lock().unwrap().get(k)
    {
        return Ok(Some(span.clone()));
    }
    let f = lance::dataset::fragment::FileFragment::new(ds, meta.clone());
    let rows = match meta.num_rows() {
        Some(n) => n,
        None => f.count_rows(None).await.map_err(Error::storage)?,
    };
    if rows == 0 {
        return Ok(None);
    }
    let b = f
        .take(&[0, rows as u32 - 1], pos)
        .await
        .map_err(Error::storage)?;
    let span = Span {
        first: pos_at(&b, 0),
        last: pos_at(&b, 1),
    };
    if let Some(k) = k {
        let mut kept = SPANS.lock().unwrap();
        if kept.len() >= KEPT {
            kept.clear();
        }
        kept.insert(k, span.clone());
    }
    Ok(Some(span))
}

fn pos_at(b: &RecordBatch, i: usize) -> Vec<i64> {
    b.column(0)
        .as_list::<i32>()
        .value(i)
        .as_primitive::<arrow::datatypes::Int64Type>()
        .values()
        .to_vec()
}

/// How a scan reads fragments in table order.
pub(crate) enum Layout {
    /// The fragments in the order given (the manifest's, by default) are table order.
    AsGiven,
    /// Chains of fragments in table order, to merge by `_pos` when there are several.
    Chains(Vec<Vec<Fragment>>),
}

/// How to read `frags` of `ds` (`None`: all of them) in table order.
pub(crate) async fn layout(ds: &Dataset, frags: Option<&[Fragment]>) -> Result<Layout> {
    let frags = frags.unwrap_or(ds.fragments());
    let Some(spans) = spans(ds, frags).await? else {
        return Ok(Layout::AsGiven);
    };
    if spans.windows(2).all(|w| w[0].1.last < w[1].1.first) {
        return Ok(Layout::AsGiven);
    }
    Ok(Layout::Chains(
        chains(spans).into_iter().map(|c| c.fragments).collect(),
    ))
}

/// A run of fragments in table order, each after the one before.
pub(crate) struct Chain {
    pub fragments: Vec<Fragment>,
    pub rows: u64,
    last: Vec<i64>,
}

/// `spans` as chains: fragments sorted by their first `_pos`, each in the first chain that
/// ends before it starts. There are as many chains as fragments overlap at most.
pub(crate) fn chains(mut spans: Vec<(Fragment, Span)>) -> Vec<Chain> {
    spans.sort_by(|a, b| a.1.first.cmp(&b.1.first).then(a.0.id.cmp(&b.0.id)));
    let mut chains: Vec<Chain> = Vec::new();
    for (f, span) in spans {
        let rows = f.num_rows().unwrap_or(0) as u64;
        match chains.iter_mut().find(|c| c.last < span.first) {
            Some(c) => {
                c.fragments.push(f);
                c.rows += rows;
                c.last = span.last;
            }
            None => chains.push(Chain {
                fragments: vec![f],
                rows,
                last: span.last,
            }),
        }
    }
    chains
}

/// Chains of about the same size (rows within a factor of `TIER`) that compaction merges
/// once there are `TIER_CHAINS` of them, as in a log-structured merge tree: a row is
/// rewritten about once per factor of `TIER` its chain grows.
const TIER: u32 = 4;
const TIER_CHAINS: usize = 4;
/// Chains of one index coverage that compaction leaves at most: past them, it also merges
/// the smallest.
pub(crate) const MAX_CHAINS: usize = 4;
/// Rows one merge rewrites at most (an estimate, not measured: Lance's index remap holds a
/// hash map entry per row rewritten and the merge a list of addresses, about 50 bytes a
/// row, so about 800 MB). Chains past it are not merged.
const MERGE_ROWS: u64 = 1 << 24;

/// What compaction merges.
pub(crate) struct Merges {
    /// The groups of fragments it rewrites, each as one run in `_pos` order.
    pub groups: Vec<Vec<Fragment>>,
    /// Chains left in each index coverage, summed: at most `MAX_CHAINS` per coverage
    /// (bar chains past `MERGE_ROWS`), and at least the chains a read then merges.
    pub chains: usize,
    /// The index coverages of the fragments.
    pub classes: usize,
}

/// What compaction merges of `spans`. `class` names the index segments that cover a
/// fragment: a rewrite keeps fragments of one class together, as Lance's own plan does.
pub(crate) fn merges(
    spans: Vec<(Fragment, Span)>,
    class: impl Fn(&Fragment) -> Vec<usize>,
) -> Merges {
    let mut classes: HashMap<Vec<usize>, Vec<(Fragment, Span)>> = HashMap::new();
    for s in spans {
        classes.entry(class(&s.0)).or_default().push(s);
    }
    let mut out = Merges {
        groups: Vec::new(),
        chains: 0,
        classes: classes.len(),
    };
    let mut group = |chains: Vec<Chain>, left: &mut Vec<Chain>| {
        let mut rows = 0;
        let (group, rest): (Vec<Chain>, Vec<Chain>) = chains.into_iter().partition(|c| {
            rows += c.rows;
            rows <= MERGE_ROWS
        });
        left.extend(rest);
        match group.len() {
            0 => 0,
            1 => {
                left.extend(group);
                0
            }
            _ => {
                out.groups
                    .push(group.into_iter().flat_map(|c| c.fragments).collect());
                1
            }
        }
    };
    for spans in classes.into_values() {
        let mut chains = chains(spans);
        chains.sort_by_key(|c| c.rows);
        let mut tiers: HashMap<u32, Vec<Chain>> = HashMap::new();
        for c in chains {
            tiers
                .entry(c.rows.max(1).ilog(TIER as u64))
                .or_default()
                .push(c);
        }
        let (mut merged, mut left) = (0, Vec::new());
        for (_, chains) in tiers {
            if chains.len() < TIER_CHAINS {
                left.extend(chains);
            } else {
                merged += group(chains, &mut left);
            }
        }
        if left.len() + merged > MAX_CHAINS {
            left.sort_by_key(|c| c.rows);
            let n = (left.len() + merged + 1 - MAX_CHAINS).min(left.len());
            let rest = left.split_off(n);
            let smallest = std::mem::replace(&mut left, rest);
            merged += group(smallest, &mut left);
        }
        out.chains += left.len() + merged;
    }
    out
}

/// Rows a compaction's merge reads at a time.
const REWRITE_ROWS: usize = 8192;

/// `group`'s rows written in `_pos` order as new fragments of `ds`, uncommitted, as a
/// compaction task of Lance's would; and the address each row had, in the order written.
pub(crate) async fn rewrite(
    ds: &Dataset,
    mut group: Vec<Fragment>,
    params: &WriteParams,
) -> Result<(RewriteResult, Vec<u64>)> {
    // In manifest order: Lance's commit indexes past the manifest's end when a group lists a
    // later fragment before an earlier one (`handle_rewrite_fragments`).
    let at: HashMap<u64, usize> = ds
        .fragments()
        .iter()
        .enumerate()
        .map(|(i, f)| (f.id, i))
        .collect();
    group.sort_by_key(|f| at.get(&f.id).copied());
    let read = crate::tables::handle::Read {
        addressed: true,
        ..crate::tables::handle::Read::new(REWRITE_ROWS)
    };
    let rows = read.stream(ds, Some(&group)).await?;
    let schema: SchemaRef = Arc::new(Schema::from(ds.schema()));
    let addrs = Arc::new(Mutex::new(Vec::new()));
    let seen = addrs.clone();
    let target = schema.clone();
    let rows = rows.map(move |b| {
        let b = b.map_err(|e| DataFusionError::External(Box::new(e)))?;
        let at = b.schema().index_of(ROW_ADDR)?;
        let a = b.column(at).as_primitive::<UInt64Type>();
        seen.lock().unwrap().extend_from_slice(a.values());
        let columns = target
            .fields()
            .iter()
            .map(|f| Ok(b.column(b.schema().index_of(f.name())?).clone()))
            .collect::<std::result::Result<Vec<_>, DataFusionError>>()?;
        Ok(RecordBatch::try_new(target.clone(), columns)?)
    });
    let source: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(schema, rows));
    let tx = lance::dataset::InsertBuilder::new(Arc::new(ds.clone()))
        .with_params(params)
        .execute_uncommitted_stream(source)
        .await
        .map_err(Error::storage)?;
    let Operation::Append { fragments } = tx.operation else {
        return Err(Error::Storage(
            "a rewrite prepared as another operation".into(),
        ));
    };
    let perm = std::mem::take(&mut *addrs.lock().unwrap());
    let mut written = RoaringTreemap::from_iter(perm.iter().copied());
    written.optimize();
    let mut row_addrs = Vec::with_capacity(written.serialized_size());
    written
        .serialize_into(&mut row_addrs)
        .map_err(Error::storage)?;
    let metrics = CompactionMetrics {
        fragments_removed: group.len(),
        fragments_added: fragments.len(),
        files_removed: group
            .iter()
            .map(|f| f.files.len() + usize::from(f.deletion_file.is_some()))
            .sum(),
        files_added: fragments.len(),
    };
    Ok((
        RewriteResult {
            metrics,
            new_fragments: fragments,
            read_version: ds.version().version,
            original_fragments: group,
            row_addrs: Some(row_addrs),
        },
        perm,
    ))
}

/// Lance's index remap for a compaction that includes [`rewrite`]s. Lance maps a rewritten
/// task's old addresses, sorted, to its new rows in order; a rewrite in `_pos` order wrote
/// its rows in another order (`perms`, each rewrite's old addresses as written), so each
/// old address takes the new address of the row written in its place.
pub(crate) struct Permuted {
    perms: Arc<Vec<Vec<u64>>>,
}

impl Permuted {
    pub(crate) fn new(perms: Vec<Vec<u64>>) -> Permuted {
        Permuted {
            perms: Arc::new(perms),
        }
    }
}

struct PermutedRemapper {
    inner: Box<dyn IndexRemapper>,
    perms: Arc<Vec<Vec<u64>>>,
}

#[async_trait::async_trait]
impl IndexRemapperOptions for Permuted {
    async fn create_remapper(&self, ds: &Dataset) -> lance::Result<Option<Box<dyn IndexRemapper>>> {
        let inner = DatasetIndexRemapperOptions::default()
            .create_remapper(ds)
            .await?;
        Ok(inner.map(|inner| {
            Box::new(PermutedRemapper {
                inner,
                perms: self.perms.clone(),
            }) as Box<dyn IndexRemapper>
        }))
    }
}

#[async_trait::async_trait]
impl IndexRemapper for PermutedRemapper {
    async fn remap_indices(
        &self,
        index_map: RowAddrRemap,
        affected_fragment_ids: &[u64],
    ) -> lance::Result<Vec<RemappedIndex>> {
        let RowAddrRemap::Direct(mut map) = index_map else {
            return Err(lance::Error::invalid_input(
                "a compaction in table order remaps indexes directly",
            ));
        };
        for perm in self.perms.iter() {
            let mut sorted = perm.clone();
            sorted.sort_unstable();
            let new: Vec<Option<u64>> = sorted
                .iter()
                .map(|a| map.get(a).copied().flatten())
                .collect();
            for (old, new) in perm.iter().zip(new) {
                map.insert(*old, new);
            }
        }
        self.inner
            .remap_indices(RowAddrRemap::direct(map), affected_fragment_ids)
            .await
    }
}

/// One stream of a merge.
struct Head {
    stream: BoxStream<'static, Result<RecordBatch>>,
    /// The batch being read and its `_pos`; `None` before the next one is read.
    batch: Option<(RecordBatch, Pos)>,
    at: usize,
    last: Option<Vec<i64>>,
    /// The batch's index among the next output's sources, once a row of it is picked.
    source: Option<usize>,
}

struct Merge {
    heads: Vec<Head>,
    /// The heads with rows left, by their next row.
    order: Vec<usize>,
    started: bool,
    /// The batches the next output takes rows from, and its runs: (batch, first row, rows).
    sources: Vec<RecordBatch>,
    runs: Vec<(usize, usize, usize)>,
    rows: usize,
    batch_rows: usize,
}

/// `streams`, each in `_pos` order, merged into one in `_pos` order, in batches of at most
/// `batch_rows`. Each step takes the run of rows of the stream with the first row that no
/// other stream's next row comes before; an output of long runs concatenates them, one of
/// short runs gathers its rows. A stream whose rows go back in `_pos` fails the read.
pub(crate) fn merge(
    streams: Vec<BoxStream<'static, Result<RecordBatch>>>,
    batch_rows: usize,
) -> BoxStream<'static, Result<RecordBatch>> {
    let state = Merge {
        heads: streams
            .into_iter()
            .map(|stream| Head {
                stream,
                batch: None,
                at: 0,
                last: None,
                source: None,
            })
            .collect(),
        order: Vec::new(),
        started: false,
        sources: Vec::new(),
        runs: Vec::new(),
        rows: 0,
        batch_rows: batch_rows.max(1),
    };
    futures::stream::try_unfold(state, |mut st| async move {
        Ok(st.next().await?.map(|b| (b, st)))
    })
    .boxed()
}

/// A batch's `_pos` values, each compared as a slice.
struct Pos {
    offsets: arrow::buffer::OffsetBuffer<i32>,
    values: arrow::buffer::ScalarBuffer<i64>,
}

impl Pos {
    fn of(b: &RecordBatch) -> Result<Pos> {
        let l = b
            .column_by_name("_pos")
            .and_then(|c| c.as_list_opt::<i32>())
            .ok_or_else(|| Error::Storage("a merged read without _pos".into()))?;
        let values = l
            .values()
            .as_primitive_opt::<arrow::datatypes::Int64Type>()
            .ok_or_else(|| Error::Storage("_pos is not a list of int64".into()))?;
        Ok(Pos {
            offsets: l.offsets().clone(),
            values: values.values().clone(),
        })
    }

    fn at(&self, i: usize) -> &[i64] {
        &self.values[self.offsets[i] as usize..self.offsets[i + 1] as usize]
    }

    fn len(&self) -> usize {
        self.offsets.len() - 1
    }
}

/// Read `h`'s next batch with rows; false at its end.
async fn load(h: &mut Head) -> Result<bool> {
    while let Some(b) = h.stream.try_next().await? {
        if b.num_rows() == 0 {
            continue;
        }
        let pos = Pos::of(&b)?;
        let back = h.last.as_deref().is_some_and(|l| l > pos.at(0))
            || (1..pos.len()).any(|i| pos.at(i - 1) > pos.at(i));
        if back {
            return Err(Error::Storage(
                "rows of a fragment are out of table order (_pos)".into(),
            ));
        }
        h.last = Some(pos.at(pos.len() - 1).to_vec());
        h.batch = Some((b, pos));
        h.at = 0;
        return Ok(true);
    }
    Ok(false)
}

fn head(h: &Head) -> &[i64] {
    let (_, pos) = h.batch.as_ref().unwrap();
    pos.at(h.at)
}

/// Runs an output averages at least to be concatenated rather than gathered row by row.
const CONCAT_RUN_ROWS: usize = 32;

impl Merge {
    /// Read `i`'s next batch if it has none, and put it back in `order` by its next row.
    async fn place(&mut self, i: usize) -> Result<()> {
        if self.heads[i].batch.is_none() && !load(&mut self.heads[i]).await? {
            return Ok(());
        }
        let heads = &self.heads;
        let key = head(&heads[i]);
        let at = self.order.partition_point(|j| head(&heads[*j]) <= key);
        self.order.insert(at, i);
        Ok(())
    }

    async fn next(&mut self) -> Result<Option<RecordBatch>> {
        if !self.started {
            self.started = true;
            for i in 0..self.heads.len() {
                self.place(i).await?;
            }
        }
        while self.rows < self.batch_rows {
            let Some(&lead) = self.order.first() else {
                break;
            };
            let end = {
                let h = &self.heads[lead];
                let (batch, pos) = h.batch.as_ref().unwrap();
                let mut end = batch.num_rows();
                if let Some(n) = self.order.get(1) {
                    let bound = head(&self.heads[*n]);
                    let mut lo = h.at + 1;
                    while lo < end {
                        let mid = (lo + end) / 2;
                        if pos.at(mid) < bound {
                            lo = mid + 1;
                        } else {
                            end = mid;
                        }
                    }
                }
                end.min(h.at + self.batch_rows - self.rows)
            };
            let h = &mut self.heads[lead];
            let (batch, _) = h.batch.as_ref().unwrap();
            let source = *h.source.get_or_insert_with(|| {
                self.sources.push(batch.clone());
                self.sources.len() - 1
            });
            self.runs.push((source, h.at, end - h.at));
            self.rows += end - h.at;
            h.at = end;
            if h.at == batch.num_rows() {
                h.batch = None;
                h.source = None;
            }
            self.order.remove(0);
            self.place(lead).await?;
        }
        self.flush()
    }

    fn flush(&mut self) -> Result<Option<RecordBatch>> {
        let sources = std::mem::take(&mut self.sources);
        let runs = std::mem::take(&mut self.runs);
        let rows = std::mem::replace(&mut self.rows, 0);
        for h in &mut self.heads {
            h.source = None;
        }
        match runs[..] {
            [] => return Ok(None),
            [(b, at, n)] => return Ok(Some(sources[b].slice(at, n))),
            _ => {}
        }
        if rows >= runs.len() * CONCAT_RUN_ROWS {
            let slices: Vec<RecordBatch> = runs
                .iter()
                .map(|(b, at, n)| sources[*b].slice(*at, *n))
                .collect();
            return arrow::compute::concat_batches(&slices[0].schema(), &slices)
                .map(Some)
                .map_err(Error::storage);
        }
        let picks: Vec<(usize, usize)> = runs
            .iter()
            .flat_map(|(b, at, n)| (*at..at + n).map(move |r| (*b, r)))
            .collect();
        let refs: Vec<&RecordBatch> = sources.iter().collect();
        arrow::compute::interleave_record_batch(&refs, &picks)
            .map(Some)
            .map_err(Error::storage)
    }
}

/// Whether the rows of `b` are in `_pos` order (true without `_pos`).
pub fn sorted_by_pos(b: &RecordBatch) -> bool {
    let Some(l) = b.column_by_name("_pos").map(|c| c.as_list::<i32>()) else {
        return true;
    };
    let values = l.values().as_primitive::<arrow::datatypes::Int64Type>();
    let offsets = l.value_offsets();
    let at = |i: usize| &values.values()[offsets[i] as usize..offsets[i + 1] as usize];
    (1..l.len()).all(|i| at(i - 1) <= at(i))
}

/// The rows of `b` in `_pos` order.
pub fn sort_by_pos(b: RecordBatch) -> Result<RecordBatch> {
    if sorted_by_pos(&b) {
        return Ok(b);
    }
    let l = b.column_by_name("_pos").unwrap().as_list::<i32>();
    let values = l.values().as_primitive::<arrow::datatypes::Int64Type>();
    let offsets = l.value_offsets();
    let at = |i: usize| &values.values()[offsets[i] as usize..offsets[i + 1] as usize];
    let mut idx: Vec<u32> = (0..l.len() as u32).collect();
    idx.sort_by(|x, y| at(*x as usize).cmp(at(*y as usize)));
    arrow::compute::take_record_batch(&b, &arrow::array::UInt32Array::from(idx))
        .map_err(Error::storage)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fragment(id: u64, rows: usize, first: i64, last: i64) -> (Fragment, Span) {
        let mut f = Fragment::new(id);
        f.physical_rows = Some(rows);
        (
            f,
            Span {
                first: vec![first],
                last: vec![last],
            },
        )
    }

    fn ids(groups: &[Vec<Fragment>]) -> Vec<Vec<u64>> {
        groups
            .iter()
            .map(|g| {
                let mut ids: Vec<u64> = g.iter().map(|f| f.id).collect();
                ids.sort();
                ids
            })
            .collect()
    }

    #[test]
    fn compaction_merges_chains_of_one_size_once_there_are_four() {
        let none = |_: &Fragment| vec![];
        // A large chain, then five commits of 100 rows that each span it.
        let mut spans = vec![fragment(0, 100_000, 0, 999_999)];
        spans.extend((1..6).map(|i| fragment(i, 100, i as i64, 900_000 + i as i64)));
        assert_eq!(chains(spans.clone()).len(), 6);
        let m = merges(spans.clone(), none);
        assert_eq!(ids(&m.groups), vec![vec![1, 2, 3, 4, 5]]);
        assert_eq!((m.chains, m.classes), (2, 1));
        // Three of a size wait for a fourth.
        assert!(merges(spans[..4].to_vec(), none).groups.is_empty());
        // Fragments other index segments cover are merged apart.
        let class = |f: &Fragment| if f.id <= 3 { vec![0] } else { vec![] };
        let m = merges(spans.clone(), class);
        assert!(m.groups.is_empty());
        assert_eq!((m.chains, m.classes), (6, 2));
        // A merge rewrites at most `MERGE_ROWS` rows.
        let big = MERGE_ROWS as usize / 3;
        let spans: Vec<_> = (0..4).map(|i| fragment(i, big, i as i64, 100)).collect();
        assert_eq!(ids(&merges(spans, none).groups), vec![vec![0, 1, 2]]);
    }

    #[test]
    fn compaction_leaves_at_most_max_chains_of_one_coverage() {
        // Chains of sizes 4^1..4^12, three of each: no tier has four.
        let spans: Vec<_> = (0..36u64)
            .map(|i| fragment(i, 4usize.pow(1 + i as u32 / 3), i as i64, 1000))
            .collect();
        let m = merges(spans, |_| vec![]);
        assert_eq!(m.chains, MAX_CHAINS);
        // The smallest are merged.
        assert_eq!(
            ids(&m.groups),
            vec![(0..(37 - MAX_CHAINS) as u64).collect::<Vec<u64>>()]
        );
    }
}
