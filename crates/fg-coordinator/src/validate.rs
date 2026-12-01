//! Round validation before any PUT. A column typed two ways, or an `_id` one job writes twice,
//! fails the job of the later part (never a fence or relet), and the closure is recomputed
//! without it.
//!
//! `_id`s hold no coordinator memory between rounds. Each part's sorted `_id` hashes arrive as
//! `Msg::Ids` with the version of the `_id` runs its writer probed. The round merge-joins the
//! parts against each other, and against the committed `_id` runs registered after the oldest
//! probed version, looked up for the parts' keys only (`keymap::lookup`): another job's
//! committed id is an upsert, whose old row this round deletes; another job's id in this round
//! leaves the later part and its stream's rest for the next round.

use crate::intake::{Pending, StreamId, Taken};
use arrow_array::cast::AsArray;
use arrow_array::types::{UInt32Type, UInt64Type};
use arrow_schema::{Field, Schema};
use fg_logic::commit::{self, Fail, Side, Verdict};
use fg_model::formats::Row;
use fg_model::ids::{FileId, JobId, Key, Pos, RowAddr, TableId};
use fg_model::wire::{Ids as IdsMsg, Part};
use fg_model::{Error, Result};
use fg_store::keymap::{self, Run};
use fg_store::{catalog::Catalog, objstore::Store, tables};
use lance::deps::datafusion::{arrow::util::display::array_value_to_string, common::TableReference as Named};
use std::collections::{BTreeMap, BTreeSet};

/// Where an `_id` row is: its position (evidence; empty for a committed row) and its address.
pub type At = (Pos, Row);

/// The rows of a `Msg::Ids` body, sorted by hash.
pub fn id_rows(msg: &IdsMsg) -> Result<Vec<(Key, At)>> {
    let b = &msg.body;
    let col = |n: &str| b.column_by_name(n).ok_or_else(|| Error::Invalid(format!("Ids without {n}")));
    let ids = col("id")?.as_fixed_size_binary_opt().ok_or_else(|| Error::Invalid("Ids.id type".into()))?;
    let pos =
        Pos::from_arrow(col("pos")?.as_list_opt().ok_or_else(|| Error::Invalid("Ids.pos type".into()))?)?;
    let file =
        col("file")?.as_primitive_opt::<UInt64Type>().ok_or_else(|| Error::Invalid("Ids.file".into()))?;
    let row = col("row")?.as_primitive_opt::<UInt32Type>().ok_or_else(|| Error::Invalid("Ids.row".into()))?;
    let mut out = Vec::with_capacity(b.num_rows());
    for (i, pos) in pos.into_iter().enumerate() {
        let key = Key(ids.value(i).try_into().map_err(|_| Error::Invalid("Ids.id width".into()))?);
        out.push((key, (pos, Row { file: FileId(file.value(i)), row: row.value(i) })));
    }
    if !out.is_sorted_by_key(|e| e.0) {
        return Err(Error::Invalid(format!("Ids of part {} are not sorted", msg.seq)));
    }
    Ok(out)
}

/// What the `_id` join of one table's parts decides.
#[derive(Clone, PartialEq, Eq, Debug, Default)]
pub struct Ids {
    /// Old rows that upserts replace.
    pub deletes: Vec<RowAddr>,
    pub failed: Vec<(JobId, String)>,
    /// The parts, by index, that wait for the next round.
    pub defer: BTreeSet<usize>,
}

/// Joins a table's parts, in stream and seq order, with the committed rows they hit, one side
/// per committing job.
pub fn ids(committed: &[(JobId, &[(Key, At)])], parts: &[(JobId, &[(Key, At)])]) -> Ids {
    let all = committed.iter().chain(parts);
    let tagged: Vec<Vec<(Key, (usize, At))>> = all
        .clone()
        .enumerate()
        .map(|(i, (_, ids))| ids.iter().map(|(k, at)| (*k, (i, at.clone()))).collect())
        .collect();
    let jobs: Vec<JobId> = all.map(|s| s.0).collect();
    let sides: Vec<Side<_>> = tagged.iter().zip(&jobs).map(|(ids, job)| Side { job: *job, ids }).collect();
    let (mut out, n) = (Ids::default(), committed.len());
    let pos = |at: &(usize, At)| format!("{:?}", at.1.0.0);
    // Verdicts between committed rows were acted on in their own round.
    let parts_only = |v: &Verdict<(usize, At)>| match v {
        Verdict::Upsert { new: at, .. } | Verdict::Drop(at) => at.0 >= n,
        Verdict::Fail(Fail::Duplicate { second: at, .. }) => at.0 >= n,
        Verdict::Fail(Fail::Type { .. }) => unreachable!("the join compares ids only"),
    };
    for v in commit::join(&sides).into_iter().filter(parts_only) {
        match v {
            Verdict::Upsert { old, .. } if old.0 < n => {
                out.deletes.push(RowAddr::new(old.1.1.file, old.1.1.row))
            }
            Verdict::Upsert { new, .. } => _ = out.defer.insert(new.0 - n),
            Verdict::Drop(at) => {
                out.failed.push((jobs[at.0], format!("_id twice in a part at {}", pos(&at))))
            }
            Verdict::Fail(Fail::Duplicate { id, first, second }) => {
                let why = format!("_id {id} written twice, at {} and {}", pos(&first), pos(&second));
                out.failed.push((jobs[second.0], why));
            }
            Verdict::Fail(Fail::Type { .. }) => unreachable!("filtered"),
        }
    }
    out
}

/// Committed rows the taken parts' `_id`s hit, per table: one side per committing job.
pub type Hits = BTreeMap<TableId, Vec<(JobId, Vec<(Key, At)>)>>;

/// Looks the taken parts' `_id`s up in the `_id` runs of each table committed after the oldest
/// version its parts probed, and counts the version rows read. No `_id`s cost nothing.
pub async fn hits(store: &Store, catalog: &Catalog, taken: &Taken) -> Result<(Hits, u64)> {
    let mut by_table: BTreeMap<TableId, (u64, Vec<Key>)> = BTreeMap::new();
    // A row the round's parts void (a view's −1 row) is gone when they rewrite its `_id`.
    let voided: BTreeSet<(TableId, FileId, u32)> = taken
        .iter()
        .flat_map(|((_, t), ps)| ps.iter().flat_map(|p| &p.part.voids).map(move |v| (*t, v)))
        .flat_map(|(t, (f, rows))| rows.iter().map(move |r| (t, *f, *r)))
        .collect();
    for ((_, t), ps) in taken {
        for p in ps.iter().filter(|p| !p.ids.is_empty()) {
            let e = by_table.entry(*t).or_insert((u64::MAX, vec![]));
            e.0 = e.0.min(p.probed);
            e.1.extend(p.ids.iter().map(|r| r.0));
        }
    }
    let (mut out, mut read) = (Hits::new(), 0);
    for (t, (probed, mut keys)) in by_table {
        let Some(head) = catalog.head(t).await? else { continue };
        let files = catalog.files(t, head).await?;
        let newer: Vec<_> =
            files.iter().rev().filter(|f| f.version > probed && f.column_name.is_none()).collect();
        if newer.is_empty() {
            continue;
        }
        keys.sort();
        keys.dedup();
        let run = |f: &&fg_model::record::File| Run {
            path: tables::file_path(store, t, &format!("f{}", f.id.0)),
            tail: f.tail_start..f.tail_end,
        };
        let runs: Vec<Run> = newer.iter().map(run).collect();
        let found = keymap::lookup::<Row>(store, &runs, &keys).await?;
        let version: BTreeMap<FileId, u64> = newer.iter().map(|f| (f.id, f.version)).collect();
        let live =
            |(k, row): (Key, Option<Row>)| Some((k, row.filter(|r| !voided.contains(&(t, r.file, r.row)))?));
        let hit: Vec<(Key, Row)> = keys.into_iter().zip(found).filter_map(live).collect();
        // The versions of the hit rows only: reading all of a table's versions grows with its age.
        let versions: BTreeSet<u64> = hit.iter().filter_map(|(_, r)| version.get(&r.file).copied()).collect();
        let filter = format!("table_id = ? AND version IN (-1{})", ",?".repeat(versions.len()));
        let binds = std::iter::once(t.0.into()).chain(versions.iter().map(|v| (*v).into())).collect();
        let q = fg_model::record::Query { filter: Some(filter), binds, ..Default::default() };
        let rows = catalog.rows::<fg_model::record::Version>(q).await?;
        read += rows.len() as u64;
        let jobs: BTreeMap<u64, JobId> = rows.into_iter().filter_map(|v| Some((v.version, v.job?))).collect();
        let mut sides: BTreeMap<JobId, Vec<(Key, At)>> = BTreeMap::new();
        for (k, row) in hit {
            let job = version.get(&row.file).and_then(|v| jobs.get(v)).copied().unwrap_or(JobId(0));
            sides.entry(job).or_default().push((k, (Pos::default(), row)));
        }
        out.insert(t, sides.into_iter().collect());
    }
    Ok((out, read))
}

/// The jobs failed by type validation, with the evidence; a `Null` (in `[]`) takes the other type.
fn types(parts: &[(JobId, &Part)], stored: &Stored) -> Vec<(JobId, String)> {
    let mut seen: BTreeMap<TableId, Schema> = BTreeMap::new();
    let mut failed = vec![];
    for (job, p) in parts {
        // A written fragment keeps its types: each stored column must be written as stored.
        let name = fg_store::schema::type_name;
        let stored = p.files.iter().flat_map(|f| &f.columns).filter_map(|(n, t)| {
            let have = stored.get(&p.table)?.field_with_name(n).ok()?.data_type();
            let t = value_type(n, t).ok()?.data_type().clone();
            let differ = name(have) != name(&t) && commit::filled(have, &t).is_none();
            differ.then(|| format!("column {n} is {have}; the part writes {t}"))
        });
        if let Some(why) = stored.into_iter().next() {
            failed.push((*job, why));
            continue;
        }
        let cells = p.cells.iter().map(|c| (&c.column, &c.value_type));
        let columns = cells.chain(p.files.iter().flat_map(|f| f.columns.iter().map(|(n, t)| (n, t))));
        let fields: Result<Vec<Field>> = columns.map(|(n, t)| value_type(n, t)).collect();
        let schema = match fields {
            Ok(f) => Schema::new(f),
            Err(e) => {
                failed.push((*job, e.to_string()));
                continue;
            }
        };
        let before = seen.entry(p.table).or_insert_with(Schema::empty);
        match commit::types(&[(before, Pos::default()), (&schema, Pos::default())]) {
            Some(Fail::Type { column, first, second }) => {
                failed.push((*job, format!("column {column} is {} and {}", first.0, second.0)))
            }
            _ => {
                let mut fields: Vec<Field> = before.fields().iter().map(|f| f.as_ref().clone()).collect();
                for f in schema.fields() {
                    let fill = |g: &Field| commit::filled(g.data_type(), f.data_type()).expect("types agree");
                    match fields.iter_mut().find(|g| g.name() == f.name()) {
                        Some(g) => *g = g.clone().with_data_type(fill(g)),
                        None => fields.push(f.as_ref().clone().with_metadata(Default::default())),
                    }
                }
                *before = Schema::new(fields);
            }
        }
    }
    failed
}

/// `rows` with each column the table stores cast to its stored type (none before its first rows). A column whose type does
/// not widen to it (the rule job outputs follow), or widens past it (a fragment column keeps its
/// type), fails naming the column. An all-null stored column takes the rows' type first (`retype_nulls`).
pub(crate) async fn typed(
    cx: &crate::edits::Ctx<'_>,
    (t, table): (TableId, &str),
    rows: &arrow_array::RecordBatch,
) -> Result<arrow_array::RecordBatch> {
    let (store, catalog) = (cx.store, cx.catalog);
    if catalog.head(t).await?.is_none() {
        return Ok(rows.clone());
    }
    let schema = async || {
        let ctx = fg_store::sql::context(store, catalog).await?;
        let named = if table.starts_with("fg.") { Named::from(table) } else { Named::bare(table) }; // as written
        let provider =
            ctx.table_provider(named).await.map_err(|e| Error::Failed(format!("table {table}: {e}")));
        Ok::<_, Error>(provider?.schema())
    };
    let mut stored = schema().await?;
    if retype_nulls(store, catalog, t, &stored, &rows.schema()).await? | widen(cx, t, &stored, rows).await? {
        stored = schema().await?;
    }
    let (mut fields, mut columns) = (vec![], vec![]);
    for (f, c) in rows.schema().fields().iter().zip(rows.columns()) {
        let (n, t, name) = (f.name(), f.data_type(), fg_store::schema::type_name);
        let have = match stored.field_with_name(n) {
            Ok(have) if name(have.data_type()) != name(t) => have.data_type(),
            _ => {
                fields.push(f.clone());
                columns.push(c.clone());
                continue;
            }
        };
        if fg_store::schema::widen(n, have, t).ok().as_ref() != Some(have) {
            let value = (0..c.len()).find(|i| c.is_valid(*i)).map(|i| array_value_to_string(c, i));
            let (have, t) = (have.to_string().to_lowercase(), t.to_string().to_lowercase());
            let value = value.transpose()?.unwrap_or_default();
            return Err(Error::Invalid(format!("column {n} holds {have}; {t} value {value:?} does not fit")));
        }
        columns.push(fg_store::schema::cast(n, c, have)?);
        fields.push(std::sync::Arc::new(f.as_ref().clone().with_data_type(have.clone())));
    }
    let schema = Schema::new_with_metadata(fields, rows.schema().metadata().clone());
    Ok(arrow_array::RecordBatch::try_new(std::sync::Arc::new(schema), columns)?)
}

/// Gives each all-null stored column that `rows` bring values for their type (with its metadata, such
/// as a codec tag), as one Edit version; whether it did.
async fn retype_nulls(
    store: &Store,
    catalog: &Catalog,
    t: TableId,
    stored: &Schema,
    rows: &Schema,
) -> Result<bool> {
    use arrow_schema::DataType::Null;
    let null = |n: &str| stored.field_with_name(n).is_ok_and(|h| h.data_type() == &Null);
    let new: Vec<_> = rows.fields().iter().filter(|f| f.data_type() != &Null && null(f.name())).collect();
    let Some(head) = catalog.head_row(t).await?.filter(|_| !new.is_empty()) else { return Ok(false) };
    let mut lance = if head.lance == 0 { head.version } else { head.lance };
    for f in new {
        lance = tables::retype(store, t, lance, f.name(), f).await?;
    }
    let (from, to, kind) = (Some(head.version), head.version + 1, fg_model::record::VersionKind::Edit);
    let (lance, files, coverage) = (Some(lance), vec![], vec![]);
    let advance =
        fg_store::catalog::Advance { table: t, from, to, lance, kind, rows: 0, job: None, files, coverage };
    catalog.commit(&fg_store::catalog::RoundRecord { advances: vec![advance], ..Default::default() }).await?;
    Ok(true)
}

/// Widens each stored column that `rows` bring a wider type for (an int column given a float), one
/// version each; whether it did.
async fn widen(
    cx: &crate::edits::Ctx<'_>,
    t: TableId,
    stored: &Schema,
    rows: &arrow_array::RecordBatch,
) -> Result<bool> {
    let mut done = false;
    for f in rows.schema().fields() {
        let Ok(have) = stored.field_with_name(f.name()) else { continue };
        let (have, to) = (have.data_type(), f.data_type());
        let wider = fg_store::schema::widen(f.name(), have, to).ok().as_ref() == Some(to);
        if have != to && have != &arrow_schema::DataType::Null && wider {
            let ids = cx.blocks.files(tables::widen_ids(cx.catalog, t).await?).await?;
            tables::widen(cx.store, cx.catalog, t, f.name(), to, ids).await?;
            done = true;
        }
    }
    Ok(done)
}

/// Column `name`'s type as `DataFile.columns`, `CellFile.value_type` and `files.value_type` hold it: its
/// Arrow field as JSON, with its metadata at every depth.
pub fn value_type(name: &str, t: &str) -> Result<Field> {
    let f: Field = serde_json::from_str(t).map_err(|e| Error::Corrupt(format!("column type {t}: {e}")))?;
    Ok(f.with_name(name))
}

/// The files a part writes.
pub fn provides(p: &Part) -> impl Iterator<Item = FileId> + '_ {
    let errors = p.errors.iter().map(|f| f.id);
    p.cells.iter().map(|c| c.id).chain(p.files.iter().map(|f| f.id)).chain(errors)
}

/// The packs of `p` whose PUT landed.
pub fn landed(p: &Part) -> impl Iterator<Item = FileId> + '_ {
    p.packs.iter().map(|f| f.id).filter(|f| !p.pending.contains(f))
}

/// What a round keeps of the parts it took.
#[derive(Debug, Default)]
pub struct Plan {
    /// How many parts of each taken stream commit; the rest go back to the intake.
    pub keep: Vec<usize>,
    pub failed: Vec<(JobId, String)>,
    pub deletes: BTreeMap<TableId, Vec<RowAddr>>,
}

/// Validates the taken parts (`job` names each stream's job): the closure within them,
/// recomputed without each failed job, and without each deferred part and its stream's rest.
/// Deps outside the taken parts were committed when they were taken.
/// The stored schemas of the tables a round writes fragments to.
pub type Stored = BTreeMap<TableId, arrow_schema::SchemaRef>;

/// The stored schemas of the tables with rows that `taken` writes fragments to.
pub(crate) async fn stored(s: &crate::Shared, taken: &Taken) -> Result<Stored> {
    let mut out = Stored::new();
    for (id, ps) in taken {
        if !out.contains_key(&id.1)
            && ps.iter().any(|p| !p.part.files.is_empty())
            && s.catalog.head(id.1).await?.is_some()
        {
            out.insert(id.1, s.facts.stored(&s.store, &s.catalog, id.1).await?);
        }
    }
    Ok(out)
}

pub fn plan(taken: &Taken, job: impl Fn(StreamId) -> JobId, hits: &Hits, stored: &Stored) -> Plan {
    let mut limits: Vec<usize> = taken.iter().map(|(_, ps)| ps.len()).collect();
    let mut failed: Vec<(JobId, String)> = vec![];
    let all: BTreeSet<FileId> =
        taken.iter().flat_map(|(_, ps)| ps.iter().flat_map(|p| provides(&p.part))).collect();
    loop {
        let streams: Vec<Vec<commit::Part<FileId>>> = taken
            .iter()
            .zip(&limits)
            .map(|((_, ps), n)| {
                let part = |p: &Pending| commit::Part {
                    deps: p.part.deps.clone(),
                    provides: provides(&p.part).collect(),
                };
                ps[..*n].iter().map(part).collect()
            })
            .collect();
        let slices: Vec<&[commit::Part<FileId>]> = streams.iter().map(|s| &s[..]).collect();
        let keep = commit::closure(&slices, |d| !all.contains(d));
        let mut parts: BTreeMap<TableId, Vec<(usize, usize, JobId, &Pending)>> = BTreeMap::new();
        for (s, ((id, ps), n)) in taken.iter().zip(&keep).enumerate() {
            for (i, p) in ps[..*n].iter().enumerate() {
                parts.entry(id.1).or_default().push((s, i, job(*id), p));
            }
        }
        let flat: Vec<(JobId, &Part)> = parts.values().flatten().map(|p| (p.2, &p.3.part)).collect();
        let (mut fail, mut defer, mut deletes) = (types(&flat, stored), vec![], BTreeMap::new());
        for (t, ps) in &parts {
            let committed: Vec<(JobId, &[(Key, At)])> =
                hits.get(t).into_iter().flatten().map(|(j, ids)| (*j, &ids[..])).collect();
            let mine: Vec<(JobId, &[(Key, At)])> = ps.iter().map(|p| (p.2, &p.3.ids[..])).collect();
            let v = ids(&committed, &mine);
            fail.extend(v.failed);
            defer.extend(v.defer.iter().map(|&k| (ps[k].0, ps[k].1)));
            deletes.insert(*t, v.deletes);
        }
        if fail.is_empty() && defer.is_empty() {
            return Plan { keep, failed, deletes };
        }
        for (j, why) in fail {
            for (s, (id, _)) in taken.iter().enumerate() {
                if job(*id) == j {
                    limits[s] = 0;
                }
            }
            if !failed.iter().any(|(f, _)| *f == j) {
                failed.push((j, why));
            }
        }
        for (s, i) in defer {
            limits[s] = limits[s].min(i);
        }
        limits = limits.iter().zip(&keep).map(|(l, k)| *l.min(k)).collect();
    }
}
