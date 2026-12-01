//! A stage of the Cell driver (core-model §5: PerRow / Cell / Cells / Worker).
//!
//! Per slice, each stage in turn: rows of covered fragments are skipped before any probe; the
//! others get their cell keys (`stamp::cell_keys`), probed in the op's cache key map. A hit takes
//! its value from the cell run that holds it, and its cell is stored as a reference to that run,
//! never as a copy. Misses go to the batcher, which packs, calls, splits and retries them; a row
//! that still fails is a failure record, never a cached cell. A 1→1 cell is a 1→N call with n = 1
//! whose sink writes at its parent row's address.

use crate::batcher::{self, Failure, Limit, Meta, Policy};
use crate::cell::ADDR;
use crate::procs::Slots;
use crate::records::{self, CallRecord};
use crate::stamp;
use arrow_array::cast::AsArray;
use arrow_array::types::UInt64Type;
use arrow_array::{Array, ArrayRef, RecordBatch, UInt32Array, new_null_array};
use arrow_schema::DataType;
use fg_model::ids::{FileId, Key};
use fg_model::{Error, Result};
use fg_store::cellrun_io::Ref;
use fg_store::objstore::Store;
use fg_store::schema;
use futures::future::BoxFuture;
use lance::deps::datafusion::arrow::compute::{interleave, take};
use std::collections::{BTreeMap, BTreeSet};

use crate::feed::Stage;

/// Where a row's value comes from: its input, a hit, or row `j` of call `i`.
enum Source {
    Covered,
    Hit((ArrayRef, Ref, Meta)),
    Call(usize, usize),
}

/// One stage of the Cell driver: its op's cache, coverage and workers.
pub(crate) struct Column<'a> {
    pub(crate) stage: Stage,
    store: Store,
    pub(crate) slots: Slots<'a>,
    covered: BTreeSet<FileId>,
    pub(crate) hits: crate::stamp::Hits,
    policy: Policy,
    pub(crate) limit: Limit,
    /// `refresh={op: view}`: the `_id`s called again, covered or hits.
    pub(crate) sliced: BTreeSet<String>,
    args: crate::records::CallArgs,
}

/// One input batch through one stage.
pub(crate) struct Computed {
    /// The input with the stage's column set.
    pub batch: RecordBatch,
    /// Failure records, see `batcher::records`.
    pub errors: Option<RecordBatch>,
    /// Call records (`fg.calls`), see `records::calls`.
    pub calls: Option<RecordBatch>,
    /// Rows computed by a call: not covered, not hits, not failed.
    pub computed: Vec<u32>,
    /// `(row, cell key, failed, hit)` of each cell the sink writes, in row order.
    pub(crate) cells: Vec<(usize, Key, bool, Option<Ref>)>,
    pub(crate) column: String,
}

impl<'a> Column<'a> {
    /// Drives `stage` on the calls of `slots`.
    pub(crate) fn new(stage: Stage, store: Store, slots: Slots<'a>) -> Column<'a> {
        let covered = crate::stamp::covered(&stage);
        let hits = crate::stamp::Hits::new(&store, &stage.cache);
        let (policy, limit) =
            (stage.policy(), Limit::new(stage.slots * stage.op.exec.concurrency.max(1) as usize));
        let args = crate::records::CallArgs::of(&stage.params);
        Column { stage, store, slots, covered, hits, policy, limit, sliced: BTreeSet::new(), args }
    }

    /// Computes the stage over `batch` but rows in `skip`, whose inputs failed: they get no
    /// call, no cell and no failure record.
    pub(crate) async fn compute(&self, batch: RecordBatch, skip: &BTreeSet<usize>) -> Result<Computed> {
        let addrs =
            batch.column_by_name(ADDR).ok_or_else(|| Error::Invalid("rows without _rowaddr".into()))?;
        let addrs = addrs.as_primitive::<UInt64Type>();
        let (n, ids) = (batch.num_rows(), batch.column_by_name("_id").and_then(|c| c.as_string_opt::<i32>()));
        let sliced = |r: usize| ids.is_some_and(|ids| self.sliced.contains(ids.value(r)));
        let covered = |r: usize| self.covered.contains(&FileId(addrs.value(r) >> 32)) && !sliced(r);
        let open: Vec<usize> = (0..n).filter(|r| !skip.contains(r) && !covered(*r)).collect();
        let (mut sources, st) = ((0..n).map(|_| Source::Covered).collect::<Vec<_>>(), &self.stage);
        let keys = match open.is_empty() {
            true => vec![],
            false => stamp::cell_keys(&st.op.op_key, &st.constants, &st.params, &batch)?,
        };
        let probed: Vec<Key> = open.iter().map(|r| keys[*r]).collect();
        let mut misses = vec![];
        for (&r, hit) in open.iter().zip(self.hits.probe(&self.store, &probed).await?) {
            match hit {
                Some(loc) if !sliced(r) => sources[r] = Source::Hit(self.hits.get(&self.store, loc).await?),
                _ => misses.push(r),
            }
        }
        let cost = st.op.exec.batch.as_ref().and_then(|b| b.cost.as_deref());
        let cost = cost.and_then(|c| batch.column_by_name(c));
        let costs = cost.map(|c| batcher::costs(&take(c, &rows(&misses), None)?)).transpose()?;
        let groups = batcher::pack(misses.len(), costs.as_deref(), st.op.exec.batch.as_ref());
        let log = std::sync::Mutex::new(vec![]);
        let call = |group: Vec<usize>| -> BoxFuture<'_, Result<(Meta, ArrayRef), batcher::Fault>> {
            let picked: Vec<usize> = group.iter().map(|i| misses[*i]).collect();
            let (batch, key, log) = (&batch, keys[picked[0]], &log);
            Box::pin(async move {
                let started = records::micros();
                let got = async {
                    let lost = |e: Error| batcher::Fault::Lost(e.to_string());
                    let args = stamp::args(&st.params, batch, &picked).map_err(lost)?;
                    let call = stamp::call(&st.op, key, args);
                    let replies = batcher::exchange(&self.slots, call, self.policy.timeout).await?;
                    batcher::values(replies, picked.len())
                };
                let got = got.await;
                let (mut log, ok) = (log.lock().unwrap(), got.is_ok());
                let attempt = 1 + log.iter().filter(|c: &&CallRecord| c.key == key).count() as u32;
                let rows = (picked.len(), got.as_ref().map_or(0, |(_, a)| a.len()));
                log.push(CallRecord { key, attempt, rows, at: (started, records::micros()), ok });
                got
            })
        };
        let called = batcher::attempt(groups, &self.policy, &self.limit, &call).await;
        let calls = records::calls(&st.op, &self.args, &log.into_inner().unwrap())?;
        let mut failed = vec![];
        let mut replies = vec![];
        for (i, (group, got)) in called.into_iter().enumerate() {
            for (j, m) in group.iter().enumerate() {
                sources[misses[*m]] = Source::Call(i, j);
                if let Err(f) = &got {
                    failed.push((misses[*m], keys[misses[group[0]]].to_string(), f.clone()));
                }
            }
            replies.push(got);
        }
        let computed =
            self.assemble(batch, sources, open.iter().map(|r| (*r, keys[*r])).collect(), replies, failed);
        Ok(Computed { calls, ..computed? })
    }

    /// Sets the stage's column from `sources` and gathers the failure records.
    fn assemble(
        &self,
        batch: RecordBatch,
        sources: Vec<Source>,
        keys: Vec<(usize, Key)>,
        replies: Vec<Result<(Meta, ArrayRef), Failure>>,
        failed: Vec<(usize, String, Failure)>,
    ) -> Result<Computed> {
        let (n, column) = (batch.num_rows(), self.stage.column.clone());
        let input = batch.column_by_name(&column).cloned();
        let called = replies.iter().filter_map(|r| r.as_ref().ok());
        let hits = sources.iter().filter_map(|s| if let Source::Hit(h) = s { Some(h) } else { None });
        let types = called.clone().map(|r| r.1.data_type()).chain(hits.clone().map(|h| h.0.data_type()));
        let field = batch.schema_ref().field_with_name(&column).ok();
        let meta = stamp::tag(called.map(|r| &r.0).chain(hits.map(|h| &h.2)), field);
        let mut ty = DataType::Null;
        for t in input.iter().map(|a| a.data_type()).chain(types) {
            ty = schema::widen(&column, &ty, t)?;
        }
        let as_ty = |a: ArrayRef| match a.data_type() == &ty {
            true => Ok(a),
            false => schema::cast(&column, &a, &ty),
        };
        let input = match input {
            Some(a) => as_ty(a)?,
            None => new_null_array(&ty, n),
        };
        let mut arrays = vec![input, new_null_array(&ty, 1)];
        let first = arrays.len();
        for r in &replies {
            arrays.push(r.as_ref().map_or_else(|_| Ok(new_null_array(&ty, 0)), |(_, a)| as_ty(a.clone()))?);
        }
        let (mut at, mut computed, mut refs) = (vec![], vec![], BTreeMap::new());
        for (r, s) in sources.into_iter().enumerate() {
            at.push(match s {
                Source::Covered => (0, r),
                Source::Hit((a, to, _)) => {
                    arrays.push(as_ty(a)?);
                    refs.insert(r, to);
                    (arrays.len() - 1, 0)
                }
                Source::Call(i, j) if replies[i].is_ok() => {
                    computed.push(r as u32);
                    (first + i, j)
                }
                Source::Call(..) => (1, 0),
            });
        }
        let refs_: Vec<&dyn Array> = arrays.iter().map(|a| a.as_ref()).collect();
        let values = interleave(&refs_, &at)?;
        let batch = stamp::with_column(&batch, &column, meta, values)?;
        let records: Vec<(usize, String, &Failure)> =
            failed.iter().map(|f| (f.0, f.1.clone(), &f.2)).collect();
        let errors = batcher::records(&batch, &column, &self.stage.op.name, &records)?;
        let failed_row = |r: usize| failed.iter().any(|f| f.0 == r);
        let cells = keys.into_iter().map(|(r, k)| (r, k, failed_row(r), refs.get(&r).copied())).collect();
        Ok(Computed { batch, errors, calls: None, computed, cells, column })
    }
}

pub(crate) fn rows(rows: &[usize]) -> UInt32Array {
    UInt32Array::from_iter_values(rows.iter().map(|r| *r as u32))
}
