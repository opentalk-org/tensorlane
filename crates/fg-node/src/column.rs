//! Cell driver stage: coverage, cache probe, batcher calls, and cell assembly.

use crate::batcher::{self, Failure, Limit, Meta, Policy};
use crate::flight::{Answer, Running, Tries};
use crate::storage::Ref;
use crate::{
    cell::{ADDR, Probed},
    procs::Slots,
    records::{self, CallRecord},
    stages::Stage,
    stamp,
};
use arrow_array::{
    Array, ArrayRef, RecordBatch, UInt32Array, cast::AsArray, new_null_array, types::UInt64Type,
};
use arrow_schema::DataType;
use fg_model::{
    Error, Result,
    formats::Loc,
    ids::{FileId, Key},
};
use fg_store::{objstore::Store, schema};
use futures::future::BoxFuture;
use lance::deps::datafusion::arrow::compute::{interleave, take};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, atomic::Ordering::Relaxed};

pub(crate) type Early<'a> = dyn Fn(Computed) -> Result<()> + Sync + 'a;

enum Source {
    Covered,
    Hit((ArrayRef, Ref, Meta)),
    Call(usize, usize),
}

pub(crate) struct Column<'a> {
    pub(crate) stage: Stage,
    pub(crate) store: Store,
    pub(crate) slots: Slots<'a>,
    pub(crate) covered: BTreeSet<FileId>,
    pub(crate) hits: crate::stages::Hits,
    policy: Policy,
    pub(crate) limit: Limit,
    pub(crate) sliced: BTreeSet<String>,
    pub(crate) slice_pred: Option<String>,
    pub(crate) only: bool,
    pub(crate) read_hits: std::sync::atomic::AtomicBool,
    args: crate::records::CallArgs,
}

pub(crate) struct Computed {
    pub batch: RecordBatch,
    pub errors: Option<RecordBatch>,
    pub calls: Option<RecordBatch>,
    pub computed: Vec<u32>,
    pub(crate) cells: Vec<(usize, Key, bool, Option<Ref>)>,
    pub(crate) column: String,
}

impl<'a> Column<'a> {
    pub(crate) fn new(stage: Stage, store: Store, slots: Slots<'a>) -> Column<'a> {
        let (covered, hits) =
            (crate::stages::covered(&stage), crate::stages::Hits::new(&store, &stage.cache));
        let per_row_timeout = stage.op.exec.batch.is_none() && stage.op.exec.timeout_ms.is_some();
        let queued = if per_row_timeout { 1 } else { batcher::QUEUED };
        let limit = Limit::with_rows(stage.slots * stage.op.exec.concurrency.max(1) as usize * queued, 1);
        let (policy, args) = (stage.policy(), crate::records::CallArgs::of(&stage.params));
        let (sliced, slice_pred, only, read_hits) = (BTreeSet::new(), None, false, true.into());
        Column {
            stage,
            store,
            slots,
            covered,
            hits,
            policy,
            limit,
            sliced,
            slice_pred,
            only,
            read_hits,
            args,
        }
    }

    pub(crate) async fn computed(
        &self,
        batch: RecordBatch,
        skip: &BTreeSet<usize>,
        p: Probed,
        (turn, early): (Option<crate::slots::Turn>, Option<&Early<'_>>),
    ) -> Result<Computed> {
        let Probed { open, keys, hits } = p;
        let (open, probed): (Vec<usize>, Vec<_>) =
            open.into_iter().zip(hits).filter(|(r, _)| !skip.contains(r)).unzip();
        let (mut sources, st) =
            ((0..batch.num_rows()).map(|_| Source::Covered).collect::<Vec<_>>(), &self.stage);
        let (hit, misses): (Vec<_>, Vec<_>) = open.iter().zip(&probed).partition(|(_, h)| h.is_some());
        let locs: Vec<Loc> = hit.iter().filter_map(|p| p.1.map(|c| c.at)).collect();
        let values = self.hits.values(&self.store, &locs, self.read_hits.load(Relaxed)).await?;
        hit.iter().zip(values).for_each(|(p, v)| sources[*p.0] = Source::Hit(v));
        let misses: Vec<usize> = misses.into_iter().map(|(r, _)| *r).collect();
        let cost =
            st.op.exec.batch.as_ref().and_then(|b| b.cost.as_deref()).and_then(|c| batch.column_by_name(c));
        let costs = cost.map(|c| batcher::costs(&take(c, &rows(&misses), None)?)).transpose()?;
        let per_row_timeout = st.op.exec.batch.is_none() && self.policy.timeout.is_some();
        let rows_per = if per_row_timeout {
            1
        } else if misses.len() >= 256 {
            misses.len()
        } else {
            self.limit.rows()
        };
        let groups = batcher::pack(
            misses.len(),
            rows_per,
            costs.as_deref(),
            self.limit.capped(st.op.exec.batch.as_ref()).as_ref(),
        );
        let (n, at) = (hit.len(), (records::micros(), records::micros()));
        let cached = hit.first().map(|(r, _)| CallRecord {
            key: keys[**r],
            attempt: 1,
            rows: (0, 0),
            at,
            ok: true,
            stats: None,
            cached: n,
        });
        let (log, turn) = (Mutex::new(Vec::from_iter(cached)), Mutex::new(turn));
        let (committed, failure) = (Mutex::new(vec![false; batch.num_rows()]), Mutex::new(None));
        let addr_col = batch.column_by_name(ADDR).expect("input has _rowaddr").clone();
        let addr_schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            ADDR,
            addr_col.data_type().clone(),
            false,
        )]));
        let commit = |at: &[usize], meta: &Meta, a: &ArrayRef| {
            let Some(early) = early else { return };
            let mut done = committed.lock().unwrap();
            let fresh: Vec<usize> = (0..at.len()).filter(|j| !done[at[*j]]).collect();
            let rows: Vec<usize> = fresh.iter().map(|j| at[*j]).collect();
            let got = (!fresh.is_empty()).then(|| -> Result<()> {
                let vals = if fresh.len() == at.len() { a.clone() } else { stamp::slice_or_take(a, &fresh)? };
                let part =
                    RecordBatch::try_new(addr_schema.clone(), vec![stamp::slice_or_take(&addr_col, &rows)?])?;
                let ks = rows.iter().enumerate().map(|(j, r)| (j, keys[*r])).collect();
                let srcs = (0..rows.len()).map(|j| Source::Call(0, j)).collect();
                early(self.assemble(part, srcs, ks, vec![Ok((meta.clone(), vals))], vec![])?)
            });
            match got.transpose() {
                Ok(_) => rows.iter().for_each(|r| done[*r] = true),
                Err(e) => drop(failure.lock().unwrap().get_or_insert(e)),
            }
        };
        let done = |group: &[usize], got: &Result<(Meta, ArrayRef), Failure>, bad: &[usize]| {
            if let Ok((meta, a)) = got {
                let good: Vec<usize> = (0..group.len()).filter(|j| !bad.contains(j)).collect();
                let at: Vec<usize> = good.iter().map(|j| misses[group[*j]]).collect();
                let vals = if bad.is_empty() { Ok(a.clone()) } else { stamp::slice_or_take(a, &good) };
                if let Ok(a) = vals {
                    commit(&at, meta, &a);
                }
            }
        };
        let call =
            |group: Vec<usize>, run: Option<Arc<Running>>| -> BoxFuture<'_, Answer<(Meta, ArrayRef)>> {
                let picked: Vec<usize> = group.iter().map(|i| misses[*i]).collect();
                let (batch, key, log, keys, commit) = (&batch, keys[picked[0]], &log, &keys, &commit);
                let turn = turn.lock().unwrap().take();
                Box::pin(async move {
                    let (started, mut stats, mut opened) =
                        (records::micros(), None, std::time::Instant::now());
                    let got = async {
                        let lost = |e: Error| batcher::Fault::Lost(e.to_string());
                        let mut args = stamp::args(&st.params, batch, &picked).map_err(lost)?;
                        if st.op.exec.batch.is_none() {
                            args = stamp::seeded(args, picked.iter().map(|r| keys[*r])).map_err(lost)?;
                        }
                        let call = stamp::call(&st.op, key, args, &st.params);
                        let at = (self.policy.timeout, turn, &mut opened);
                        let (mut answered, mut typed, mut raised) = (0, None, vec![]);
                        let mut seen = |m: &fg_model::wire::Msg| match (m, &run) {
                            (fg_model::wire::Msg::Gave(k), Some(r)) => drop(r.gave(*k as usize)),
                            (fg_model::wire::Msg::Batch(b), _) => {
                                let from = answered;
                                answered += b.num_rows();
                                let live = run.as_ref().map_or(picked.len(), |r| r.live());
                                if let Ok(((meta, a), bad)) =
                                    batcher::values(vec![fg_model::wire::Msg::Batch(b.clone())], b.num_rows())
                                {
                                    typed = Some((meta.clone(), a.data_type().clone()));
                                    raised.extend(bad.iter().map(|(j, f)| (from + j, f.clone())));
                                    let ok: Vec<usize> = (0..b.num_rows())
                                        .filter(|j| from + j < live && !bad.iter().any(|f| f.0 == *j))
                                        .collect();
                                    let at: Vec<usize> = ok.iter().map(|j| picked[from + j]).collect();
                                    let vals = if ok.len() == b.num_rows() {
                                        Ok(a)
                                    } else {
                                        stamp::slice_or_take(&a, &ok)
                                    };
                                    if let Ok(a) = vals {
                                        commit(&at, &meta, &a);
                                    }
                                }
                            }
                            _ => {}
                        };
                        let replies = match batcher::exchange(&self.slots, call, at, &mut seen).await {
                            Ok(replies) => replies,
                            Err(fault) => {
                                let (Some(r), Some((meta, ty))) = (&run, typed) else { return Err(fault) };
                                if fault.timed_out() {
                                    self.limit.restart();
                                }
                                let n = r.gave(answered + 1);
                                raised.retain(|f| f.0 < n);
                                raised.extend((answered < n).then_some((answered, fault)));
                                return Ok(((meta, new_null_array(&ty, n)), raised));
                            }
                        };
                        stats = replies.iter().rev().find_map(|m| {
                            if let fg_model::wire::Msg::Stats(s) = m { Some(*s) } else { None }
                        });
                        batcher::values(replies, run.as_ref().map_or(picked.len(), |r| r.end()))
                    };
                    let got = got.await;
                    let ran = run.as_ref().map_or(picked.len(), |r| r.end());
                    if matches!(&got, Ok((_, bad)) if ran > 1 || bad.is_empty()) {
                        let took = stats
                            .map_or(opened.elapsed(), |s| std::time::Duration::from_secs_f64(s.worker_s));
                        self.limit.timed(ran, took);
                    }
                    let ok = got.is_ok();
                    if ran > 0 || !ok {
                        let mut log = log.lock().unwrap();
                        let attempt = 1 + log.iter().filter(|c: &&CallRecord| c.key == key).count() as u32;
                        let rows = (ran, got.as_ref().map_or(0, |((_, a), bad)| a.len() - bad.len()));
                        let at = (started, records::micros());
                        log.push(CallRecord { key, attempt, rows, at, ok, stats, cached: 0 });
                    }
                    got
                })
            };
        let handoff = st.op.exec.batch.is_none() && self.policy.timeout.is_none();
        let tries = Tries { policy: &self.policy, limit: &self.limit, call: &call, done: &done, handoff };
        let called = crate::flight::attempt(groups, &tries).await;
        if let Some(e) = failure.into_inner().unwrap() {
            return Err(e);
        }
        let calls = records::calls(&st.op, &self.args, &log.into_inner().unwrap())?;
        let (mut failed, mut replies) = (vec![], vec![]);
        for (i, (group, got)) in called.into_iter().enumerate() {
            for (j, m) in group.iter().enumerate() {
                sources[misses[*m]] = Source::Call(i, j);
                if let Err(f) = &got {
                    failed.push((misses[*m], keys[misses[group[0]]].to_string(), f.clone()));
                }
            }
            replies.push(got);
        }
        let mut computed =
            self.assemble(batch, sources, open.iter().map(|r| (*r, keys[*r])).collect(), replies, failed)?;
        let committed = committed.into_inner().unwrap();
        computed.cells.retain(|c| !committed[c.0]);
        Ok(Computed { calls, ..computed })
    }

    pub(crate) async fn probe(
        &self,
        batch: &RecordBatch,
        fresh: &BTreeSet<usize>,
        known: &stamp::Known,
    ) -> Result<Probed> {
        let addrs = batch
            .column_by_name(ADDR)
            .ok_or_else(|| Error::Invalid("rows without _rowaddr".into()))?
            .as_primitive::<UInt64Type>();
        let (n, ids) = (batch.num_rows(), batch.column_by_name("_id").and_then(|c| c.as_string_opt::<i32>()));
        let pred_addrs = if let Some(pred) = &self.slice_pred {
            eval_pred_addrs(batch, pred).await?
        } else {
            BTreeSet::new()
        };
        let sliced = |r: usize| {
            pred_addrs.contains(&addrs.value(r)) || ids.is_some_and(|i| self.sliced.contains(i.value(r)))
        };
        let open = |r: usize| sliced(r) || fresh.contains(&r);
        let stored = |r: usize| self.covered.contains(&FileId(addrs.value(r) >> 32));
        let covered = |r: usize| {
            if self.only { !fresh.contains(&r) && (!sliced(r) || stored(r)) } else { stored(r) && !open(r) }
        };
        let (open, st): (Vec<usize>, _) = ((0..n).filter(|r| !covered(*r)).collect(), &self.stage);
        let keys = match open.is_empty() {
            true => vec![],
            false => stamp::cell_keys(&st.op.op_key, &st.constants, (&st.params, &st.streams), batch, known)?,
        };
        let probed: Vec<Key> = open.iter().map(|r| keys[*r]).collect();
        let mut hits = self.hits.probe(&self.store, &probed).await?;
        for kept in st.keys.iter().filter(|k| **k != st.op.op_key) {
            let missed: Vec<usize> = (0..open.len()).filter(|i| hits[*i].is_none()).collect();
            if missed.is_empty() {
                break;
            }
            let old = stamp::cell_keys(kept, &st.constants, (&st.params, &st.streams), batch, known)?;
            let old: Vec<Key> = missed.iter().map(|i| old[open[*i]]).collect();
            let found = self.hits.probe(&self.store, &old).await?;
            missed.into_iter().zip(found).for_each(|(i, h)| hits[i] = h);
        }
        let hits: Vec<_> =
            open.iter().zip(hits).map(|(r, h)| h.filter(|_| self.only || !sliced(*r))).collect();
        let misses: Vec<usize> = open.iter().zip(&hits).filter(|h| h.1.is_none()).map(|h| *h.0).collect();
        if misses.len() >= 1024 {
            self.slots.warm(misses.len() / 512);
        }
        if !misses.is_empty() && stamp::has_blob(batch.schema_ref()) {
            crate::storage::prefetch_blobs(&self.store, &stamp::args(&st.params, batch, &misses)?);
        }
        Ok(Probed { open, keys, hits })
    }

    pub(crate) fn per_call(&self) -> usize {
        self.limit.per_call(self.stage.op.exec.batch.as_ref())
    }

    pub(crate) async fn probed(&self, batch: &RecordBatch) -> Result<Probed> {
        self.probe(batch, &BTreeSet::new(), &Default::default()).await
    }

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
        if let (DataType::Null, Some(d)) = (&ty, &self.stage.declared) {
            ty = d.clone();
        }
        let as_ty = |a: ArrayRef| if a.data_type() == &ty { Ok(a) } else { schema::cast(&column, &a, &ty) };
        let input = input.map_or_else(|| Ok(new_null_array(&ty, n)), as_ty)?;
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
                    (arrays.push(as_ty(a)?), refs.insert(r, to), (arrays.len() - 1, 0)).2
                }
                Source::Call(i, j) if replies[i].is_ok() => (computed.push(r as u32), (first + i, j)).1,
                Source::Call(..) => (1, 0),
            });
        }
        let straight = at.len() == n && at.iter().enumerate().all(|(r, &(a, j))| a == first && j == r);
        let values = match straight && arrays.get(first).is_some_and(|a| a.len() == n) {
            true => arrays.swap_remove(first),
            false => interleave(&arrays.iter().map(Arc::as_ref).collect::<Vec<_>>(), &at)?,
        };
        let batch = stamp::with_column(&batch, &column, meta, values)?;
        let records: Vec<_> = failed.iter().map(|f| (f.0, f.1.clone(), &f.2)).collect();
        let errors = crate::records::records(&batch, &column, &self.stage.op.name, &records)?;
        let cells = keys
            .into_iter()
            .map(|(r, k)| (r, k, failed.iter().any(|f| f.0 == r), refs.get(&r).copied()))
            .collect();
        Ok(Computed { batch, errors, calls: None, computed, cells, column })
    }
}

async fn eval_pred_addrs(batch: &RecordBatch, pred: &str) -> Result<BTreeSet<u64>> {
    let ctx = fg_store::functions::new_ctx();
    let bad =
        |e: lance::deps::datafusion::error::DataFusionError| Error::Invalid(format!("slice `{pred}`: {e}"));
    ctx.register_batch("__fg_frag", batch.clone()).map_err(bad)?;
    let df = ctx.sql(&format!("SELECT {ADDR} FROM __fg_frag WHERE {pred}")).await.map_err(bad)?;
    let out = df.collect().await.map_err(bad)?;
    Ok(out.iter().flat_map(|b| b.column(0).as_primitive::<UInt64Type>().values().iter().copied()).collect())
}

pub(crate) fn rows(rows: &[usize]) -> UInt32Array {
    UInt32Array::from_iter_values(rows.iter().map(|r| *r as u32))
}
