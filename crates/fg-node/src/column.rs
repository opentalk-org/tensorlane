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
use crate::flight::{Answer, Running, Tries};
use crate::procs::Slots;
use crate::records::{self, CallRecord};
use crate::stages::Stage;
use crate::stamp;
use arrow_array::cast::AsArray;
use arrow_array::types::UInt64Type;
use arrow_array::{Array, ArrayRef, RecordBatch, UInt32Array, new_null_array};
use arrow_schema::DataType;
use fg_model::{Error, Result, formats::Loc, ids::FileId, ids::Key};
use fg_store::{cellrun_io::Ref, objstore::Store, schema};
use futures::future::BoxFuture;
use lance::deps::datafusion::arrow::compute::{interleave, take, take_record_batch};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, Mutex};

/// Where a slice's cells go as soon as their values are known.
pub(crate) type Early<'a> = dyn Fn(Computed) -> Result<()> + Sync + 'a;

/// Where a row's value comes from: its input, a hit, or row `j` of call `i`.
enum Source {
    Covered,
    Hit((ArrayRef, Ref, Meta)),
    Call(usize, usize),
}

/// One stage of the Cell driver: its op's cache, coverage and workers.
pub(crate) struct Column<'a> {
    pub(crate) stage: Stage,
    pub(crate) store: Store,
    pub(crate) slots: Slots<'a>,
    pub(crate) covered: BTreeSet<FileId>,
    pub(crate) hits: crate::stages::Hits,
    policy: Policy,
    pub(crate) limit: Limit,
    /// `refresh={op: view}`: the `_id`s called again, covered or hits.
    pub(crate) sliced: BTreeSet<String>,
    /// `fg retry`: `sliced` holds the only rows to call; the rest stay as they are.
    pub(crate) only: bool,
    pub(crate) read_hits: std::sync::atomic::AtomicBool, // the lease reads hits' values (`Hits::values`)
    args: crate::records::CallArgs,
}

/// One input batch through one stage.
pub(crate) struct Computed {
    /// The input with the stage's column set.
    pub batch: RecordBatch,
    /// Failure records, see `records::records`.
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
        let covered = crate::stages::covered(&stage);
        let hits = crate::stages::Hits::new(&store, &stage.cache);
        let (policy, limit) = (
            stage.policy(),
            Limit::new(stage.slots * stage.op.exec.concurrency.max(1) as usize * batcher::QUEUED),
        );
        let args = crate::records::CallArgs::of(&stage.params);
        let (sliced, only, read_hits) = (BTreeSet::new(), false, true.into());
        Column { stage, store, slots, covered, hits, policy, limit, sliced, only, read_hits, args }
    }

    /// `compute` over rows probed already (`probed`); `turn` hears its first call's turn. With
    /// `early`, each row's cells go there as soon as its value is known (while other rows of its
    /// call still run), and the result holds the rest.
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
        let cost = st.op.exec.batch.as_ref().and_then(|b| b.cost.as_deref());
        let cost = cost.and_then(|c| batch.column_by_name(c));
        let costs = cost.map(|c| batcher::costs(&take(c, &rows(&misses), None)?)).transpose()?;
        let cap = self.limit.cap().min(u32::MAX as usize) as u32;
        let spec = st
            .op
            .exec
            .batch
            .as_ref()
            .map(|b| fg_logic::ir::BatchSpec { max_items: b.max_items.min(cap), ..b.clone() });
        let groups = batcher::pack(misses.len(), self.limit.rows(), costs.as_deref(), spec.as_ref());
        // The batch's hits: one call record (`fg.calls.rows_cached`).
        let (n, at) = (hit.len(), (records::micros(), records::micros()));
        let cached = hit.first().map(|(r, _)| {
            let (key, rows, stats) = (keys[**r], (0, 0), None); // no row read by a call
            CallRecord { key, attempt: 1, rows, at, ok: true, stats, cached: n }
        });
        let (log, turn) = (std::sync::Mutex::new(Vec::from_iter(cached)), std::sync::Mutex::new(turn));
        let (committed, failure) = (Mutex::new(BTreeSet::new()), Mutex::new(None));
        // Commits the cells of slice rows `at` (values `a`) not committed yet.
        let commit = |at: &[usize], meta: &Meta, a: &ArrayRef| {
            let Some(early) = early else { return };
            let mut done = committed.lock().unwrap();
            let fresh: Vec<usize> = (0..at.len()).filter(|j| !done.contains(&at[*j])).collect();
            let rows: Vec<usize> = fresh.iter().map(|j| at[*j]).collect();
            let got = take(a, &self::rows(&fresh), None).map_err(Error::from).and_then(|a| {
                let keys = rows.iter().enumerate().map(|(j, r)| (j, keys[*r])).collect();
                let sources = (0..rows.len()).map(|j| Source::Call(0, j)).collect();
                let part = take_record_batch(&batch, &self::rows(&rows))?;
                early(self.assemble(part, sources, keys, vec![Ok((meta.clone(), a))], vec![])?)
            });
            match got {
                Ok(()) => done.extend(rows),
                Err(e) => drop(failure.lock().unwrap().get_or_insert(e)),
            }
        };
        let done = |group: &[usize], got: &Result<(Meta, ArrayRef), Failure>, bad: &[usize]| {
            if let Ok((meta, a)) = got {
                let good: Vec<usize> = (0..group.len()).filter(|j| !bad.contains(j)).collect();
                let at: Vec<usize> = good.iter().map(|j| misses[group[*j]]).collect();
                if let Ok(a) = take(a, &self::rows(&good), None) {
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
                        let at = (self.policy.timeout.map(|t| t * picked.len() as u32), turn, &mut opened);
                        // Rows reported so far (sent in order), their type and the ones that raised.
                        let (mut answered, mut typed, mut raised) = (0, None, vec![]);
                        let mut seen = |m: &fg_model::wire::Msg| match (m, &run) {
                            (fg_model::wire::Msg::Gave(k), Some(r)) => drop(r.gave(*k as usize)),
                            (fg_model::wire::Msg::Batch(b), _) => {
                                let from = answered;
                                answered += b.num_rows();
                                let live = run.as_ref().map_or(picked.len(), |r| r.live());
                                let msg = vec![fg_model::wire::Msg::Batch(b.clone())];
                                if let Ok(((meta, a), bad)) = batcher::values(msg, b.num_rows()) {
                                    typed = Some((meta.clone(), a.data_type().clone()));
                                    raised.extend(bad.iter().map(|(j, f)| (from + j, f.clone())));
                                    let ok: Vec<usize> = (0..b.num_rows())
                                        .filter(|j| from + j < live && !bad.iter().any(|f| f.0 == *j))
                                        .collect();
                                    let at: Vec<usize> = ok.iter().map(|j| picked[from + j]).collect();
                                    if let Ok(a) = take(&a, &self::rows(&ok), None) {
                                        commit(&at, &meta, &a);
                                    }
                                }
                            }
                            _ => {}
                        };
                        let replies = match batcher::exchange(&self.slots, call, at, &mut seen).await {
                            Ok(replies) => replies,
                            // Failed after rows answered: those stand, the running row failed (an
                            // attempt) and the rows after it go to calls of their own.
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
                    let ran = run.as_ref().map_or(picked.len(), |r| r.end()); // rows not handed off
                    if matches!(&got, Ok((_, bad)) if ran > 1 || bad.is_empty()) {
                        let took = stats
                            .map_or(opened.elapsed(), |s| std::time::Duration::from_secs_f64(s.worker_s)); // not queued
                        self.limit.timed(ran, took); // not a cold slot's start
                    }
                    let (mut log, ok) = (log.lock().unwrap(), got.is_ok());
                    let attempt = 1 + log.iter().filter(|c: &&CallRecord| c.key == key).count() as u32;
                    let rows = (picked.len(), got.as_ref().map_or(0, |((_, a), bad)| a.len() - bad.len()));
                    let at = (started, records::micros());
                    log.push(CallRecord { key, attempt, rows, at, ok, stats, cached: 0 });
                    got
                })
            };
        let handoff = st.op.exec.batch.is_none();
        let tries = Tries { policy: &self.policy, limit: &self.limit, call: &call, done: &done, handoff };
        let called = crate::flight::attempt(groups, &tries).await;
        if let Some(e) = failure.into_inner().unwrap() {
            return Err(e);
        }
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
        let mut computed =
            self.assemble(batch, sources, open.iter().map(|r| (*r, keys[*r])).collect(), replies, failed)?;
        let committed = committed.into_inner().unwrap();
        computed.cells.retain(|c| !committed.contains(&c.0));
        Ok(Computed { calls, ..computed })
    }

    /// The rows of `batch` that are not covered, every row's cell key, and the cache hit of each
    /// open row (none for a row `refresh=` calls again).
    pub(crate) async fn probe(
        &self,
        batch: &RecordBatch,
        fresh: &BTreeSet<usize>,
        known: &stamp::Known,
    ) -> Result<Probed> {
        let addrs =
            batch.column_by_name(ADDR).ok_or_else(|| Error::Invalid("rows without _rowaddr".into()))?;
        let addrs = addrs.as_primitive::<UInt64Type>();
        let (n, ids) = (batch.num_rows(), batch.column_by_name("_id").and_then(|c| c.as_string_opt::<i32>()));
        let sliced = |r: usize| ids.is_some_and(|ids| self.sliced.contains(ids.value(r)));
        let open = |r: usize| sliced(r) || fresh.contains(&r);
        let stored = |r: usize| self.covered.contains(&FileId(addrs.value(r) >> 32));
        // `fg retry`: only sliced rows run, and they hit what an earlier retry stored.
        let covered = |r: usize| match self.only {
            true => !fresh.contains(&r) && (!sliced(r) || stored(r)),
            false => stored(r) && !open(r),
        };
        let (open, st): (Vec<usize>, _) = ((0..n).filter(|r| !covered(*r)).collect(), &self.stage);
        let keys = match open.is_empty() {
            true => vec![],
            false => stamp::cell_keys(&st.op.op_key, &st.constants, (&st.params, &st.streams), batch, known)?,
        };
        let probed: Vec<Key> = open.iter().map(|r| keys[*r]).collect();
        let mut hits = self.hits.probe(&self.store, &probed).await?;
        // `keep=`: a row the new key misses hits a kept key's cell (a partial run covers no fragment).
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
        if !misses.is_empty() {
            fg_store::blobs::ahead(&self.store, &stamp::args(&st.params, batch, &misses)?); // before `cut`
        }
        Ok(Probed { open, keys, hits })
    }

    /// The rows of one call: `Limit::cut` for a row op, `max_items` capped by OOMs for a `Batch` op.
    pub(crate) fn per_call(&self) -> usize {
        let cap = self.limit.cap();
        self.stage
            .op
            .exec
            .batch
            .as_ref()
            .map_or_else(|| self.limit.cut(), |b| (b.max_items.max(1) as usize).min(cap))
    }

    /// `batch` probed once, to cut into slices (`Probed::cut`).
    pub(crate) async fn probed(&self, batch: &RecordBatch) -> Result<Probed> {
        self.probe(batch, &BTreeSet::new(), &Default::default()).await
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
        if ty == DataType::Null
            && let Some(declared) = &self.stage.declared
        {
            ty = declared.clone(); // no value typed it (every row failed): the op's declared type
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
        let errors = crate::records::records(&batch, &column, &self.stage.op.name, &records)?;
        let failed_row = |r: usize| failed.iter().any(|f| f.0 == r);
        let cells = keys.into_iter().map(|(r, k)| (r, k, failed_row(r), refs.get(&r).copied())).collect();
        Ok(Computed { batch, errors, calls: None, computed, cells, column })
    }
}

pub(crate) fn rows(rows: &[usize]) -> UInt32Array {
    UInt32Array::from_iter_values(rows.iter().map(|r| *r as u32))
}

/// A batch's probe (`Column::probe`): its open rows, their cell keys and their cache hits.
#[derive(Debug)]
pub(crate) struct Probed {
    pub(crate) open: Vec<usize>,
    keys: Vec<Key>,
    pub(crate) hits: Vec<Option<fg_logic::commit::CellLoc>>,
}

impl Probed {
    /// The next slice of a batch of `n` rows from row `from`, with at most `per` rows that miss
    /// (the widest call of the lease's stages, so a later `Batch` stage packs whole calls), and
    /// its part of the probe. Hits and covered rows cost no call, so they never cut: a batch of
    /// hits is one slice. Cut as each slice starts, a slice takes the rows per call of then.
    pub(crate) fn cut(&self, from: usize, per: usize, n: usize) -> (Range<usize>, Probed) {
        let at = self.open.partition_point(|r| *r < from);
        let mut misses = self.open[at..].iter().zip(&self.hits[at..]).filter(|(_, h)| h.is_none());
        let end = misses.nth(per.max(1)).map_or(n, |(r, _)| *r);
        (from..end, self.slice(from..end))
    }

    /// The probe of the rows in `r`, numbered from `r.start`.
    fn slice(&self, r: Range<usize>) -> Probed {
        let (a, b) = (self.open.partition_point(|i| *i < r.start), self.open.partition_point(|i| *i < r.end));
        let picked = self.open[a..b].iter().zip(&self.hits[a..b]);
        let (open, hits) = picked.map(|(i, h)| (i - r.start, *h)).unzip();
        let keys = self.keys.get(r).map_or(vec![], <[Key]>::to_vec);
        Probed { open, keys, hits }
    }
}
