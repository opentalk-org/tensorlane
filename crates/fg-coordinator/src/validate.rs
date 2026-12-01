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
use arrow_schema::{DataType, Field, Schema};
use fg_logic::commit::{self, Fail, Side, Verdict};
use fg_model::formats::{Loc, Row};
use fg_model::ids::{FileId, JobId, Key, Pos, RowAddr, TableId};
use fg_model::record::File;
use fg_model::wire::{Ids as IdsMsg, Part};
use fg_model::{Error, Result};
use fg_store::keymap::{self, Run};
use fg_store::{catalog::Catalog, objstore::Store, tables};
use std::borrow::Cow;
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
/// per committing job. `own`, per part: the rows its restarted chains' kept links wrote.
pub fn ids(committed: &[(JobId, &[(Key, At)])], parts: &[(JobId, &[(Key, At)])], own: &[&[Loc]]) -> Ids {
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
    let ours = |old: &(usize, At), part: usize| {
        let has = |l: &Loc| l.file == old.1.1.file && (l.row..l.row + l.n).contains(&old.1.1.row);
        own.get(part).is_some_and(|locs| locs.iter().any(has))
    };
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
            Verdict::Fail(Fail::Duplicate { first, second, .. })
                if first.0 < n && ours(&first, second.0 - n) =>
            {
                out.deletes.push(RowAddr::new(first.1.1.file, first.1.1.row))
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
pub async fn hits(store: &Store, catalog: &Catalog, taken: &Taken, own: &[Vec<Loc>]) -> Result<(Hits, u64)> {
    // A restarted chain's parts also hit its kept links' rows, though it probed past them.
    let owned: BTreeSet<FileId> = own.iter().flatten().map(|l| l.file).collect();
    let mut by_table: BTreeMap<TableId, (u64, Vec<Key>)> = BTreeMap::new();
    // A row the round's parts void (a view's −1 row) is gone when they rewrite its `_id`.
    let voided: BTreeSet<(TableId, RowAddr)> = taken
        .iter()
        .flat_map(|((_, t), ps)| ps.iter().flat_map(|p| &p.part.voids).map(move |v| (*t, v)))
        .flat_map(|(t, (f, rows))| rows.iter().map(move |r| (t, RowAddr::new(*f, *r))))
        .collect();
    for ((_, t), ps) in taken {
        for p in ps.iter().filter(|p| !p.ids.is_empty()) {
            let e = by_table.entry(*t).or_insert((u64::MAX, vec![]));
            e.0 = e.0.min(p.probed);
            e.1.extend(p.ids.iter().map(|r| r.0));
        }
    }
    let (mut out, mut read) = (Hits::new(), 0);
    for (t, (probed, keys)) in by_table {
        let Some(head) = catalog.head(t).await? else { continue };
        let files = catalog.files(t, head).await?;
        let new = |f: &&File| (f.version > probed || owned.contains(&f.id)) && f.column_name.is_none();
        let newer: Vec<_> = files.iter().rev().filter(new).collect();
        if newer.is_empty() {
            continue;
        }
        let keys: Vec<_> = BTreeSet::from_iter(keys).into_iter().collect(); // sorted, once each
        let run = |f: &&File| Run {
            path: tables::file_path(store, t, &format!("f{}", f.id.0)),
            tail: f.tail_start..f.tail_end,
        };
        let runs: Vec<Run> = newer.iter().map(run).collect();
        let mut found = keymap::lookup::<Row>(store, &runs, &keys).await?;
        let version: BTreeMap<FileId, u64> = newer.iter().map(|f| (f.id, f.version)).collect();
        let files = found.iter().flatten().map(|r| r.file).collect(); // `_id` runs name deleted rows too
        let (del, at) =
            (tables::deleted(store, catalog, t, &files).await?, |r: &Row| RowAddr::new(r.file, r.row));
        found.iter_mut().for_each(|r| *r = r.take().filter(|r| !del(at(r)) && !voided.contains(&(t, at(r)))));
        let hit: Vec<(Key, Row)> = keys.into_iter().zip(found).filter_map(|(k, r)| Some((k, r?))).collect();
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

/// A round's type verdict: failed jobs, parts that wait `(stream, index)`, columns to widen.
type Types = (Vec<(JobId, String)>, Vec<(usize, usize)>, Widen, Vec<(usize, usize, Cast)>);

/// The stored types of a part's narrower columns, as `DataFile.columns` holds them (`Refused::cast`).
pub type Cast = Vec<(String, String)>;

/// Parts refused for their writer to cast up: `(stream, seq, cast)`.
pub type Recast = Vec<(usize, u64, Cast)>;

/// The jobs failed by type validation, with the evidence; a `Null` (in `[]`) takes the other type.
/// A fragment column wider than the stored one waits for its widen; wider than another part's of
/// the round, for the next round. A part writes each column in one type (`Publisher::rows`).
fn types<'a>(parts: &[(usize, usize, JobId, &'a Part)], stored: &Stored) -> Types {
    let (mut seen, mut failed, mut defer, mut widen, mut recast) =
        (BTreeMap::new(), vec![], vec![], vec![], vec![]);
    let wider = |h: Option<&DataType>, f: &Field| fit(f.name(), h, f.data_type()) == Fit::Widen;
    let fragments =
        |p: &'a Part| p.files.iter().flat_map(|f| &f.columns).filter_map(|(n, t)| value_type(n, t).ok());
    let mut low: BTreeMap<(TableId, String), Field> = BTreeMap::new();
    for (key, f) in parts.iter().flat_map(|p| fragments(p.3).map(|f| ((p.3.table, f.name().clone()), f))) {
        let low = low.entry(key).or_insert(f.clone());
        if wider(Some(f.data_type()), low) {
            *low = f;
        }
    }
    for &(s, i, job, p) in parts {
        let field = |f: &Field| stored.get(&p.table)?.field_with_name(f.name()).ok();
        let have = |f: &Field| field(f).map(|h| h.data_type());
        let of = |f: &Field| low.get(&(p.table, f.name().clone()));
        // A part narrower than the stored column goes back to its writer, which casts it up.
        let narrow = |f: &Field| field(f).filter(|_| fit(f.name(), have(f), f.data_type()) == Fit::Up);
        let differ = |f: &Field| fit(f.name(), have(f), f.data_type()) == Fit::Refuse;
        let why = fragments(p).find(differ).map(|f| {
            format!("column {} is {}; the part writes {}", f.name(), have(&f).unwrap(), f.data_type())
        });
        if let Some(why) = why {
            failed.push((job, why));
            continue;
        }
        let cast = |h: &Field| Some((h.name().clone(), serde_json::to_string(h).ok()?));
        let cast: Cast = fragments(p).filter_map(|f| narrow(&f).and_then(cast)).collect();
        if !cast.is_empty() {
            defer.push((s, i));
            recast.push((s, i, cast));
            continue;
        }
        let late: Vec<Field> =
            fragments(p).filter(|f| wider(have(f), f) || wider(of(f).map(|l| l.data_type()), f)).collect();
        widen.extend(late.iter().filter(|f| wider(have(f), f)).map(|f| (job, p.table, f.clone())));
        if !late.is_empty() {
            defer.push((s, i));
            continue;
        }
        let cells = p.cells.iter().map(|c| (&c.column, &c.value_type));
        let columns = cells.chain(p.files.iter().flat_map(|f| f.columns.iter().map(|(n, t)| (n, t))));
        let fields: Result<Vec<Field>> = columns.map(|(n, t)| value_type(n, t)).collect();
        let schema = match fields {
            Ok(f) => Schema::new(f),
            Err(e) => {
                failed.push((job, e.to_string()));
                continue;
            }
        };
        let files: BTreeSet<&String> = p.files.iter().flat_map(|f| f.columns.iter().map(|c| &c.0)).collect();
        let before: &mut Schema = seen.entry(p.table).or_insert_with(Schema::empty);
        match fg_store::schema::merged(before, &schema, &files) {
            Ok(merged) => *before = merged,
            Err(why) => failed.push((job, why)),
        }
    }
    (failed, defer, widen, recast)
}

/// How column `name` of type `t` fits stored type `have`: `As` it is (the same type, not stored, or
/// `commit::filled`), cast `Up` (narrower; a `Null` fills), or `Widen` the stored column first.
#[derive(Clone, Copy, PartialEq, Debug)]
pub(crate) enum Fit {
    As,
    Up,
    Widen,
    Refuse,
}

pub(crate) fn fit(name: &str, have: Option<&DataType>, t: &DataType) -> Fit {
    let type_name = fg_store::schema::type_name;
    let Some(h) = have.filter(|h| type_name(h) != type_name(t)) else { return Fit::As };
    match fg_store::schema::widen(name, h, t).ok() {
        Some(to) if &to == t && h != &DataType::Null => Fit::Widen,
        Some(to) if &to == h && t != &DataType::Null => Fit::Up,
        _ if commit::filled(h, t).is_some() => Fit::As,
        _ => Fit::Refuse,
    }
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
    /// Stored columns widened after the commit (`compact::rewrite_all`), for parts that wait on them.
    pub widen: Widen,
    /// Parts narrower than their stored columns, refused for their writer to cast up: `(stream, seq, cast)`.
    pub recast: Recast,
}

/// Stored columns a round widens: `(job, table, field)`.
pub type Widen = Vec<(JobId, TableId, Field)>;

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

/// Validates the taken parts (`job` names each stream's job): the closure within them,
/// recomputed without each failed job, and without each deferred part and its stream's rest.
/// Deps outside the taken parts were committed when they were taken.
/// `own`, per taken stream: the rows its restarted chains' kept links wrote (`ids`).
pub fn plan(
    taken: &Taken,
    job: impl Fn(StreamId) -> JobId,
    hits: &Hits,
    stored: &Stored,
    own: &[Vec<Loc>],
) -> Plan {
    let mut limits: Vec<usize> = taken.iter().map(|(_, ps)| ps.len()).collect();
    let (mut failed, mut widen, mut recast): (Vec<(JobId, String)>, Widen, Recast) = (vec![], vec![], vec![]);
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
        let flat: Vec<_> = parts.values().flatten().map(|p| (p.0, p.1, p.2, &p.3.part)).collect();
        let ((mut fail, mut defer, wide, narrow), mut deletes) = (types(&flat, stored), BTreeMap::new());
        for (k, i, cast) in narrow {
            if !recast.iter().any(|r| r.0 == k) {
                recast.push((k, taken[k].1[i].part.seq, cast));
            }
        }
        for w in wide {
            if !widen.iter().any(|v| (v.1, v.2.name()) == (w.1, w.2.name())) {
                widen.push(w);
            }
        }
        for (t, ps) in &parts {
            let committed: Vec<(JobId, &[(Key, At)])> =
                hits.get(t).into_iter().flatten().map(|(j, ids)| (*j, &ids[..])).collect();
            // A row the round's parts void (a restarted call's open link) is gone before its rewrite.
            let voids = ps.iter().flat_map(|p| &p.3.part.voids);
            let gone: BTreeSet<(FileId, u32)> = voids.flat_map(|(f, r)| r.iter().map(|r| (*f, *r))).collect();
            let kept = |p: &Pending| {
                p.ids.iter().filter(|i| !gone.contains(&(i.1.1.file, i.1.1.row))).cloned().collect()
            };
            let live = ps
                .iter()
                .map(|p| if gone.is_empty() { Cow::Borrowed(&p.3.ids[..]) } else { Cow::Owned(kept(p.3)) });
            let live: Vec<Cow<[(Key, At)]>> = live.collect();
            let mine: Vec<(JobId, &[(Key, At)])> = ps.iter().zip(&live).map(|(p, l)| (p.2, &l[..])).collect();
            let owns: Vec<&[Loc]> = ps.iter().map(|p| own.get(p.0).map_or(&[][..], |o| &o[..])).collect();
            let v = ids(&committed, &mine, &owns);
            fail.extend(v.failed);
            defer.extend(v.defer.iter().map(|&k| (ps[k].0, ps[k].1)));
            deletes.insert(*t, v.deletes);
        }
        if fail.is_empty() && defer.is_empty() {
            return Plan { keep, failed, deletes, widen, recast };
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
