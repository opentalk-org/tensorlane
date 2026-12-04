//! Spilling keyed Z-set state (`Keyed`, core-model §5): bounded-memory hash index + tiered IPC runs.

use crate::zset::{POS, WEIGHT, df, positions, weighted, weights};
use arrow_array::{Array, ArrayRef, FixedSizeBinaryArray, Int8Array, RecordBatch, UInt32Array};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::compute::{
    concat_batches, filter_record_batch, interleave_record_batch, take_record_batch,
};
use datafusion::arrow::ipc::{reader::StreamReader, writer::StreamWriter};
use datafusion::arrow::row::{OwnedRow, RowConverter, SortField};
use fg_logic::keys::value_keys;
use fg_model::Result;
use fg_model::formats::{Loc, encode};
use fg_model::ids::{FileId, Key, Pos, WIDTH};
use fg_store::keymap::{Run, lookup, tiers};
use fg_store::objstore::Store;
use futures::future::try_join_all;
use lance::deps::datafusion;
use object_store::path::Path;
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

const PAGE: usize = 4096;
const KEY: &str = "__fg_k";
const INDEXED: usize = 48;

#[derive(Clone)]
pub(crate) struct Spill {
    pub store: Store,
    pub dir: String,
    pub budget: usize,
}

pub(crate) fn keys_of(column: &dyn Array) -> Result<Vec<Option<Key>>> {
    let keys = value_keys(column)?;
    Ok(keys.into_iter().enumerate().map(|(i, k)| column.is_valid(i).then_some(k)).collect())
}

pub(crate) fn consolidate(rows: &RecordBatch) -> Result<RecordBatch> {
    let schema = rows.schema();
    let columns: Vec<_> = (0..rows.num_columns()).filter(|&i| schema.field(i).name() != WEIGHT).collect();
    let data = rows.project(&columns)?;
    let fields = data.schema().fields().iter().map(|f| SortField::new(f.data_type().clone())).collect();
    let converted = RowConverter::new(fields)?.convert_columns(data.columns())?;
    let w = weights(rows)?;
    let (mut first, mut sums): (HashMap<OwnedRow, usize>, Vec<(u32, i64)>) = Default::default();
    for (i, row) in converted.iter().enumerate() {
        let at = *first.entry(row.owned()).or_insert_with(|| (sums.push((i as u32, 0)), sums.len() - 1).1);
        sums[at].1 += i64::from(w[i]);
    }
    sums.retain(|s| s.1 != 0);
    let kept = take_record_batch(rows, &sums.iter().map(|s| s.0).collect::<UInt32Array>())?;
    let w = sums.iter().map(|s| i8::try_from(s.1).map_err(|_| df("a row's weight passed 127")));
    let w: ArrayRef = Arc::new(Int8Array::from(w.collect::<Result<Vec<_>>>()?));
    let at = schema.index_of(WEIGHT)?;
    let columns = kept.columns().iter().enumerate().map(|(i, c)| if i == at { w.clone() } else { c.clone() });
    Ok(RecordBatch::try_new(schema, columns.collect())?)
}

struct Spilled {
    keys: Run,
    data: Path,
    pages: Vec<u64>,
    starts: Vec<u32>,
    rows: u64,
    last: Option<Pos>,
}

struct Writer {
    n: u64,
    data: Path,
    sink: fg_store::objstore::Sink,
    pages: Vec<u64>,
    starts: Vec<u32>,
    index: Vec<(Key, Loc)>,
    at: u32,
    last: Option<Pos>,
}

impl Writer {
    async fn push(&mut self, rows: &RecordBatch) -> Result<()> {
        for o in (0..rows.num_rows()).step_by(PAGE) {
            let page = rows.slice(o, PAGE.min(rows.num_rows() - o));
            let mut w = StreamWriter::try_new(vec![], &page.schema())?;
            w.write(&page)?;
            self.sink.write(&w.into_inner()?).await?;
            self.pages.push(self.sink.len());
            self.starts.push(self.at);
            if page.column_by_name(POS).is_some() {
                self.last = self.last.take().max(positions(&page)?.into_iter().max());
            }
            let k = page.column_by_name(KEY).ok_or_else(|| df("unkeyed page"))?;
            for i in 0..page.num_rows() {
                let key = key_at(k, i)?;
                match self.index.last_mut() {
                    Some((last, loc)) if *last == key => loc.n += 1,
                    _ => self.index.push((key, Loc { file: FileId(self.n), row: self.at, n: 1 })),
                }
                self.at += 1;
            }
        }
        Ok(())
    }

    async fn finish(self, store: &Store, dir: &str) -> Result<Spilled> {
        self.sink.finish().await?;
        let run = encode(&self.index)?;
        let (path, tail) = (Path::from(format!("{dir}/s{}.km", self.n)), 0..run.len() as u64);
        store.put(&path, run.into()).await?;
        let (data, pages, starts, rows, last) =
            (self.data, self.pages, self.starts, self.at as u64, self.last);
        Ok(Spilled { keys: Run { path, tail }, data, pages, starts, rows, last })
    }
}

pub(crate) struct Keyed {
    spill: Spill,
    schema: Option<SchemaRef>,
    mem: Vec<RecordBatch>,
    keys: Vec<Vec<Key>>,
    index: HashMap<Key, Vec<(u32, u32)>>,
    bytes: usize,
    runs: Vec<Spilled>,
    written: u64,
    keep: Option<Keep>,
}

type Keep = Arc<dyn Fn(&Pos) -> bool + Send + Sync>;

fn kept(rows: RecordBatch, keep: &Option<Keep>) -> Result<RecordBatch> {
    match keep {
        Some(keep) if rows.column_by_name(POS).is_some() => {
            let mask: Vec<bool> = positions(&rows)?.iter().map(|p| keep(p)).collect();
            Ok(filter_record_batch(&rows, &mask.into())?)
        }
        _ => Ok(rows),
    }
}

impl Keyed {
    pub(crate) fn new(spill: &Spill, name: &str) -> Keyed {
        let spill = Spill { dir: format!("{}/{name}", spill.dir), ..spill.clone() };
        let (schema, mem, keys, index, runs) = Default::default();
        Keyed { spill, schema, mem, keys, index, bytes: 0, runs, written: 0, keep: None }
    }

    #[cfg(test)]
    pub(crate) fn held(&self) -> usize {
        self.mem.iter().map(RecordBatch::num_rows).sum()
    }

    #[cfg(test)]
    pub(crate) fn runs(&self) -> usize {
        self.runs.len()
    }

    pub(crate) async fn insert(&mut self, keys: &[Option<Key>], rows: &RecordBatch) -> Result<()> {
        let rows = weighted(rows, &weights(rows)?)?;
        let rows = filter_record_batch(&rows, &keys.iter().map(Option::is_some).collect::<Vec<_>>().into())?;
        if rows.num_rows() == 0 {
            return Ok(());
        }
        let nullable = |s: SchemaRef| -> Vec<Field> {
            s.fields().iter().map(|f| f.as_ref().clone().with_nullable(true)).collect()
        };
        let schema =
            self.schema.get_or_insert_with(|| Arc::new(Schema::new(nullable(rows.schema())))).clone();
        let rows = if schema == rows.schema() { rows } else { by_name(&schema, &rows)? };
        self.hold(keys.iter().flatten().copied().collect(), rows);
        if self.bytes > self.spill.budget {
            self.flush().await?;
        }
        Ok(())
    }

    fn hold(&mut self, keys: Vec<Key>, rows: RecordBatch) {
        let b = self.mem.len() as u32;
        keys.iter().enumerate().for_each(|(i, k)| self.index.entry(*k).or_default().push((b, i as u32)));
        self.bytes += rows.get_array_memory_size() + INDEXED * rows.num_rows();
        self.keys.push(keys);
        self.mem.push(rows);
    }

    async fn flush(&mut self) -> Result<()> {
        let schema = self.schema.clone().ok_or_else(|| df("nothing to spill"))?;
        let (all, keys) = (concat_batches(&schema, &self.mem)?, self.keys.concat());
        let mut order: Vec<u32> = (0..all.num_rows() as u32).collect();
        order.sort_by_key(|&i| keys[i as usize]);
        let rows = take_record_batch(&all, &UInt32Array::from(order.clone()))?;
        let keys: Vec<Key> = order.iter().map(|&i| keys[i as usize]).collect();
        (self.mem, self.keys, self.index, self.bytes) = Default::default();
        let mut w = self.writer();
        w.push(&keyed(&rows, &keys)?).await?;
        self.runs.push(w.finish(&self.spill.store, &self.spill.dir).await?);
        let sizes: Vec<u64> = self.runs.iter().map(|r| r.rows).collect();
        if let Some(group) = tiers(&sizes).into_iter().next() {
            let inputs: Vec<Spilled> = group.iter().rev().map(|&i| self.runs.remove(i)).collect();
            let merged = self.merge(&inputs).await?;
            self.delete(&inputs).await?;
            self.runs.extend(merged);
        }
        Ok(())
    }

    async fn delete(&self, runs: &[Spilled]) -> Result<()> {
        self.spill
            .store
            .delete(runs.iter().flat_map(|r| [r.keys.path.clone(), r.data.clone()]).collect())
            .await
    }

    fn writer(&mut self) -> Writer {
        self.written += 1;
        let data = Path::from(format!("{}/s{}.arrow", self.spill.dir, self.written));
        let sink = self.spill.store.sink(data.clone());
        Writer {
            n: self.written,
            data,
            sink,
            pages: vec![0],
            starts: vec![],
            index: vec![],
            at: 0,
            last: None,
        }
    }

    async fn page(&self, r: &Spilled, p: usize) -> Result<RecordBatch> {
        let bytes = self.spill.store.get(&r.data, r.pages[p]..r.pages[p + 1]).await?;
        let mut reader = StreamReader::try_new(std::io::Cursor::new(bytes), None)?;
        Ok(reader.next().ok_or_else(|| df("an empty spilled page"))??)
    }

    async fn merge(&mut self, inputs: &[Spilled]) -> Result<Vec<Spilled>> {
        let cap = (self.spill.budget / 32).max(PAGE);
        let mut done = vec![];
        let inputs: Vec<&Spilled> = inputs.iter().filter(|r| r.rows > 0).collect();
        let heads = try_join_all(inputs.iter().map(|r| self.page(r, 0))).await?;
        let mut heads: Vec<_> = heads.into_iter().map(|page| (0usize, page, 0usize)).collect();
        let (mut out, mut w) = (vec![], self.writer());
        loop {
            let mut best: Option<(Key, usize)> = None;
            for (i, (_, page, row)) in heads.iter().enumerate().filter(|h| h.1.2 < h.1.1.num_rows()) {
                let k = key_at(page.column_by_name(KEY).expect("keyed"), *row)?;
                if best.is_none_or(|b| k < b.0) {
                    best = Some((k, i));
                }
            }
            let Some((_, i)) = best else { break };
            out.push((i, heads[i].2));
            heads[i].2 += 1;
            let page_done = heads[i].2 == heads[i].1.num_rows();
            if out.len() == PAGE || page_done {
                let batches: Vec<&RecordBatch> = heads.iter().map(|h| &h.1).collect();
                let rows = consolidate(&interleave_record_batch(&batches, &std::mem::take(&mut out))?)?;
                w.push(&kept(rows, &self.keep)?).await?;
                if w.index.len() >= cap {
                    let full = std::mem::replace(&mut w, self.writer());
                    done.push(full.finish(&self.spill.store, &self.spill.dir).await?);
                }
            }
            if page_done && heads[i].0 + 2 < inputs[i].pages.len() {
                heads[i].0 += 1;
                heads[i] = (heads[i].0, self.page(inputs[i], heads[i].0).await?, 0);
            }
        }
        done.push(w.finish(&self.spill.store, &self.spill.dir).await?);
        Ok(done)
    }

    pub(crate) async fn probe(&self, keys: &[Option<Key>]) -> Result<Option<RecordBatch>> {
        let want: Vec<Key> = keys.iter().flatten().copied().collect::<BTreeSet<_>>().into_iter().collect();
        let mut hits: Vec<Vec<u32>> = vec![vec![]; self.mem.len()];
        for (b, i) in want.iter().filter_map(|k| self.index.get(k)).flatten() {
            hits[*b as usize].push(*i);
        }
        let mut found = vec![];
        for (rows, idx) in self.mem.iter().zip(hits).filter(|h| !h.1.is_empty()) {
            found.push(take_record_batch(rows, &UInt32Array::from(idx))?);
        }
        let store = &self.spill.store;
        let looked = try_join_all(
            self.runs.iter().map(|r| lookup::<Loc>(store, std::slice::from_ref(&r.keys), &want)),
        );
        let reads = looked.await?.into_iter().zip(&self.runs).flat_map(|(locs, r)| {
            let rows: BTreeSet<u32> = locs.into_iter().flatten().flat_map(|l| l.row..l.row + l.n).collect();
            let mut by_page: HashMap<usize, Vec<u32>> = HashMap::new();
            for x in rows {
                let p = r.starts.partition_point(|s| *s <= x) - 1;
                by_page.entry(p).or_default().push(x - r.starts[p]);
            }
            by_page.into_iter().map(move |(p, idx)| async move {
                let page = self.page(r, p).await?;
                let page = take_record_batch(&page, &UInt32Array::from(idx))?;
                kept(page.project(&(0..page.num_columns() - 1).collect::<Vec<_>>())?, &self.keep)
            })
        });
        found.extend(try_join_all(reads).await?);
        let Some(f) = found.first() else { return Ok(None) };
        Ok(Some(consolidate(&concat_batches(&f.schema(), &found)?)?).filter(|b| b.num_rows() > 0))
    }

    pub(crate) async fn scan(
        &self,
        pick: impl Fn(&RecordBatch) -> Result<Vec<Option<Key>>>,
    ) -> Result<Vec<Option<Key>>> {
        let mut out = self.mem.iter().map(&pick).collect::<Result<Vec<_>>>()?.concat();
        for (r, p) in self.runs.iter().flat_map(|r| (0..r.pages.len() - 1).map(move |p| (r, p))) {
            let page = self.page(r, p).await?;
            let rows = kept(page.project(&(0..page.num_columns() - 1).collect::<Vec<_>>())?, &self.keep)?;
            out.extend(pick(&rows)?);
        }
        Ok(out)
    }

    pub(crate) async fn retain(&mut self, keep: impl Fn(&Pos) -> bool + Send + Sync + 'static) -> Result<()> {
        let keep: Keep = Arc::new(keep);
        let (gone, runs): (Vec<_>, Vec<_>) = std::mem::take(&mut self.runs)
            .into_iter()
            .partition(|r| r.last.as_ref().is_some_and(|p| !keep(p)));
        self.runs = runs;
        self.delete(&gone).await?;
        self.keep = Some(keep.clone());
        let (mem, keys) = (std::mem::take(&mut self.mem), std::mem::take(&mut self.keys));
        (self.index, self.bytes) = Default::default();
        for (rows, k) in mem.into_iter().zip(keys) {
            if rows.column_by_name(POS).is_none() {
                return Err(df("retain needs _pos"));
            }
            let mask: Vec<bool> = positions(&rows)?.iter().map(|p| keep(p)).collect();
            let k: Vec<Key> = k.into_iter().zip(&mask).filter(|e| *e.1).map(|e| e.0).collect();
            let rows = filter_record_batch(&rows, &mask.into())?;
            if rows.num_rows() > 0 {
                self.hold(k, rows);
            }
        }
        Ok(())
    }
}

fn keyed(rows: &RecordBatch, keys: &[Key]) -> Result<RecordBatch> {
    let mut fields = rows.schema().fields().to_vec();
    fields.push(Arc::new(Field::new(KEY, DataType::FixedSizeBinary(WIDTH as i32), false)));
    let mut columns = rows.columns().to_vec();
    columns.push(Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size(
        keys.iter().map(|k| Some(k.0)),
        WIDTH as i32,
    )?));
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?)
}

fn key_at(column: &dyn Array, i: usize) -> Result<Key> {
    let column = column.as_any().downcast_ref::<FixedSizeBinaryArray>().ok_or_else(|| df("__fg_k"))?;
    Ok(Key(column.value(i).try_into().map_err(|_| df("__fg_k width"))?))
}

pub(crate) fn by_name(schema: &SchemaRef, rows: &RecordBatch) -> Result<RecordBatch> {
    let column = |f: &arrow_schema::FieldRef| match rows.column_by_name(f.name()) {
        Some(c) => fg_store::schema::cast(f.name(), c, f.data_type()),
        None if f.is_nullable() => Ok(arrow_array::new_null_array(f.data_type(), rows.num_rows())),
        None => Err(df("rows of another schema in a join's state")),
    };
    let columns = schema.fields().iter().map(column).collect::<Result<Vec<_>>>()?;
    Ok(RecordBatch::try_new(schema.clone(), columns)?)
}
