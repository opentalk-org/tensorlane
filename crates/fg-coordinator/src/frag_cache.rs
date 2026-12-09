//! Incremental per-table fragment run, schema, and single-row `_id` lookup cache.

use crate::catalog::Catalog;
use crate::catalog_put::failed;
use crate::tables::Run;
use arrow_schema::{Field, Schema};
use fg_model::Result;
use fg_model::formats::Row;
use fg_model::ids::{FileId, Key, TableId};
use fg_store::objstore::Store;
use sqlx::Row as SqlRow;
use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, OnceLock};

struct FragCache {
    head: u64,
    runs: Vec<Run>,
    schema: Option<Schema>,
    last_json: Option<String>,
    singles: HashMap<Key, usize>,
    multis: Vec<usize>,
    indexed: usize,
    known_ids: Option<HashSet<Key>>,
}

type WrittenIds = HashMap<(String, TableId, FileId), Vec<Key>>;
static FRAG_CACHE: OnceLock<Mutex<HashMap<(String, TableId), FragCache>>> = OnceLock::new();
static WRITTEN_IDS: OnceLock<Mutex<WrittenIds>> = OnceLock::new();

pub(crate) fn stash_written_ids(store: &Store, t: TableId, fid: FileId, keys: Vec<Key>) {
    let mut g = WRITTEN_IDS.get_or_init(Default::default).lock().unwrap();
    if g.len() > 256 {
        g.clear();
    }
    g.insert((store.url().as_str().to_owned(), t, fid), keys);
}

pub(crate) fn invalidate_frag_cache(store: &Store, t: TableId) {
    let key = (store.url().as_str().to_owned(), t);
    FRAG_CACHE.get_or_init(Default::default).lock().unwrap().remove(&key);
}

impl Catalog {
    async fn refresh_frag_cache(&self, store: &Store, t: TableId, h: u64) -> Result<()> {
        let key = (store.url().as_str().to_owned(), t);
        let cached_head = FRAG_CACHE.get_or_init(Default::default).lock().unwrap().get(&key).map(|c| c.head);
        if cached_head == Some(h) {
            return Ok(());
        }
        if let Some(ch) = cached_head
            && h > ch
        {
            let any_ret: Option<(i64,)> = sqlx::query_as(
                "SELECT 1 FROM files WHERE table_id = ?1 AND retired IS NOT NULL AND retired > ?2 AND retired <= ?3 LIMIT 1",
            )
            .bind(t.0 as i64)
            .bind(ch as i64)
            .bind(h as i64)
            .fetch_optional(&self.pool)
            .await
            .map_err(failed("frag_delta_ret"))?;
            if any_ret.is_none() {
                let rows = sqlx::query(
                    "SELECT id, tail_start, tail_end, value_type, extra FROM files WHERE table_id = ?1 AND id = fragment AND version > ?2 AND version <= ?3 AND (retired IS NULL OR retired > ?3) ORDER BY id",
                )
                .bind(t.0 as i64)
                .bind(ch as i64)
                .bind(h as i64)
                .fetch_all(&self.pool)
                .await
                .map_err(failed("frag_delta"))?;
                let mut g = FRAG_CACHE.get_or_init(Default::default).lock().unwrap();
                if let Some(c) = g.get_mut(&key).filter(|c| c.head == ch) {
                    let mut ok = true;
                    for r in rows {
                        let extra: String = r.get(4);
                        if extra.contains("ext_parquet") {
                            ok = false;
                            break;
                        }
                        let fid = FileId(r.get::<i64, _>(0) as u64);
                        let (ts, te) = (r.get::<i64, _>(1) as u64, r.get::<i64, _>(2) as u64);
                        let gh = serde_json::from_str::<Vec<fg_model::part::TailRun>>(&extra)
                            .ok()
                            .and_then(|rs| {
                                rs.into_iter().find_map(|tr| match tr.map {
                                    fg_model::part::MapKind::Group(k) => Some(k),
                                    _ => None,
                                })
                            })
                            .unwrap_or_else(|| crate::tables::group_key(t, fid));
                        c.runs.push(Run {
                            file: fid,
                            path: object_store::path::Path::from(fg_model::edge::group_path(gh)),
                            tail: ts..te,
                        });
                        if let Some(ref mut set) = c.known_ids {
                            let wk = (key.0.clone(), t, fid);
                            match WRITTEN_IDS.get_or_init(Default::default).lock().unwrap().remove(&wk) {
                                Some(ks) if set.len() + ks.len() <= 2_000_000 => set.extend(ks),
                                _ => c.known_ids = None,
                            }
                        }
                        let vt: Option<String> = r.get(3);
                        if vt.as_deref() != c.last_json.as_deref() {
                            if let Some(ref json) = vt
                                && let Ok(sc) = serde_json::from_str::<Schema>(json)
                            {
                                c.schema = Some(match c.schema.take() {
                                    Some(prev) => merge_two_schemas(prev, sc),
                                    None => sc,
                                });
                                c.last_json = vt;
                            } else {
                                ok = false;
                                break;
                            }
                        }
                    }
                    if ok {
                        c.head = h;
                        return Ok(());
                    }
                }
            }
        }
        let files = self.files(t, h).await?;
        let mut runs = Vec::new();
        let mut schemas = Vec::new();
        let mut seen_json = HashSet::new();
        let mut last_json = None;
        for f in files.iter().filter(|f| f.id == f.fragment && f.retired.is_none()) {
            let path =
                object_store::path::Path::from(fg_model::edge::group_path(crate::tables::file_group_key(f)));
            runs.push(Run { file: f.id, path, tail: f.tail_start..f.tail_end });
            if let Some(meta) = fg_store::ext_parquet::parse_ext(f) {
                schemas.push(fg_store::ext_parquet::table_schema(&meta)?.as_ref().clone());
            } else if let Some(json) = f.value_type.as_deref() {
                last_json = Some(json.to_owned());
                if seen_json.insert(json)
                    && let Ok(sc) = serde_json::from_str::<Schema>(json)
                {
                    schemas.push(sc);
                }
            }
        }
        if schemas.is_empty()
            && let Some(f) = files.iter().rev().find(|f| f.id == f.fragment && f.retired.is_none())
            && let Ok(b) = crate::tables::read_fragment_file(store, f).await
        {
            schemas.push(b.schema().as_ref().clone());
        }
        let schema = schemas.into_iter().reduce(merge_two_schemas);
        let mut known_ids = Some(HashSet::new());
        {
            let mut wg = WRITTEN_IDS.get_or_init(Default::default).lock().unwrap();
            for f in files.iter().filter(|f| f.id == f.fragment && f.retired.is_none()) {
                if let Some(ref mut set) = known_ids {
                    if f.rows == 0 {
                        continue;
                    }
                    match wg.remove(&(key.0.clone(), t, f.id)) {
                        Some(ks) if set.len() + ks.len() <= 2_000_000 => set.extend(ks),
                        _ => known_ids = None,
                    }
                }
            }
        }
        let entry = FragCache {
            head: h,
            runs,
            schema,
            last_json,
            singles: Default::default(),
            multis: Vec::new(),
            indexed: 0,
            known_ids,
        };
        let mut g = FRAG_CACHE.get_or_init(Default::default).lock().unwrap();
        if g.len() > 256 {
            g.clear();
        }
        g.insert(key, entry);
        Ok(())
    }

    pub(crate) async fn fragment_schema_cached(
        &self,
        store: &Store,
        t: TableId,
        h: u64,
    ) -> Result<Option<Schema>> {
        self.refresh_frag_cache(store, t, h).await?;
        let key = (store.url().as_str().to_owned(), t);
        let g = FRAG_CACHE.get_or_init(Default::default).lock().unwrap();
        Ok(g.get(&key).and_then(|c| c.schema.clone()))
    }

    pub(crate) async fn lookup_ids(
        &self,
        store: &Store,
        t: TableId,
        h: u64,
        keys: &[Key],
    ) -> Result<Vec<Option<Row>>> {
        if keys.is_empty() {
            return Ok(vec![]);
        }
        self.refresh_frag_cache(store, t, h).await?;
        let key = (store.url().as_str().to_owned(), t);
        let need: Vec<Run> = {
            let mut g = FRAG_CACHE.get_or_init(Default::default).lock().unwrap();
            let Some(c) = g.get_mut(&key).filter(|c| c.head == h) else {
                return Ok(vec![None; keys.len()]);
            };
            if let Some(ref set) = c.known_ids
                && !keys.iter().any(|k| set.contains(k))
            {
                return Ok(vec![None; keys.len()]);
            }
            let mut uncached = Vec::new();
            while c.indexed < c.runs.len() {
                let i = c.indexed;
                if c.runs[i].tail.end.saturating_sub(c.runs[i].tail.start) < 16 {
                    c.indexed += 1;
                    continue;
                }
                match fg_store::lancefile::cached_footer_single(
                    store,
                    &c.runs[i].path,
                    c.runs[i].tail.clone(),
                ) {
                    Some(Some(k)) => {
                        c.singles.insert(k, i);
                        c.indexed += 1;
                    }
                    Some(None) => {
                        c.multis.push(i);
                        c.indexed += 1;
                    }
                    None => {
                        uncached.extend(i..c.runs.len());
                        break;
                    }
                }
            }
            let mut idxs: Vec<usize> = c.multis.clone();
            for k in keys {
                if let Some(&ri) = c.singles.get(k) {
                    idxs.push(ri);
                }
            }
            idxs.extend(uncached);
            idxs.sort_unstable();
            idxs.dedup();
            idxs.into_iter().map(|i| c.runs[i].clone()).collect()
        };
        if need.is_empty() {
            return Ok(vec![None; keys.len()]);
        }
        crate::tables::keymap_lookup_rows(store, &need, keys).await
    }
}

fn merge_two_schemas(merged: Schema, s: Schema) -> Schema {
    let mut fs: Vec<Field> = merged.fields().iter().map(|f| (**f).clone()).collect();
    for g in &mut fs {
        if s.field_with_name(g.name()).is_err() {
            *g = g.clone().with_nullable(true);
        }
    }
    for f in s.fields() {
        if let Some(g) = fs.iter_mut().find(|g| g.name() == f.name()) {
            let dt = fg_store::schema::widen(f.name(), g.data_type(), f.data_type())
                .unwrap_or_else(|_| g.data_type().clone());
            *g = g.clone().with_data_type(dt).with_nullable(g.is_nullable() || f.is_nullable());
        } else {
            fs.push((**f).clone().with_nullable(true));
        }
    }
    Schema::new(fs)
}

pub(crate) fn leases_list(
    ns: &[fg_model::fleet::Node],
    leases: &[crate::tables::NodeLease],
) -> Result<(std::sync::Arc<Field>, arrow_array::ArrayRef)> {
    use arrow_array::{ArrayRef, Int64Array, ListArray, StringArray, StructArray};
    use arrow_schema::DataType;
    use lance::deps::datafusion::arrow::buffer::OffsetBuffer;
    use std::sync::Arc;
    let sf = Arc::new(Schema::new(vec![
        Field::new("set", DataType::Utf8, true),
        Field::new("lo", DataType::Int64, true),
        Field::new("hi", DataType::Int64, true),
    ]));
    let s_item = Arc::new(Field::new("item", DataType::Struct(sf.fields().clone()), true));
    let lf = arrow_schema::Fields::from(vec![
        Field::new("generation", DataType::Int64, true),
        Field::new("job", DataType::Utf8, true),
        Field::new("org", DataType::Utf8, true),
        Field::new("project", DataType::Utf8, true),
        Field::new("sets", DataType::List(s_item.clone()), false),
    ]);
    let item = Arc::new(Field::new("item", DataType::Struct(lf.clone()), true));
    let (mut offs, mut soffs) = (vec![0i32], vec![0i32]);
    let (mut gens, mut nj, mut orgs, mut projs) = (vec![], vec![], vec![], vec![]);
    let (mut s_set, mut s_lo, mut s_hi) = (vec![], vec![], vec![]);
    for n in ns {
        for l in leases.iter().filter(|l| l.node == n.id || l.node.starts_with(&format!("{}:", n.id))) {
            gens.push(Some(l.generation as i64));
            nj.push(l.job.to_string());
            orgs.push(l.org.clone());
            projs.push(l.project.clone());
            for s in &l.sets {
                s_set.push(s.set.clone());
                s_lo.push(Some(s.lo as i64));
                s_hi.push(Some(s.hi as i64));
            }
            soffs.push(s_set.len() as i32);
        }
        offs.push(gens.len() as i32);
    }
    let s_st = StructArray::try_new(
        sf.fields().clone(),
        vec![
            Arc::new(StringArray::from(s_set)) as ArrayRef,
            Arc::new(Int64Array::from(s_lo)),
            Arc::new(Int64Array::from(s_hi)),
        ],
        None,
    )?;
    let sets_col: ArrayRef =
        Arc::new(ListArray::try_new(s_item, OffsetBuffer::new(soffs.into()), Arc::new(s_st), None)?);
    let st = StructArray::try_new(
        lf,
        vec![
            Arc::new(Int64Array::from(gens)) as ArrayRef,
            Arc::new(StringArray::from(nj)),
            Arc::new(StringArray::from(orgs)),
            Arc::new(StringArray::from(projs)),
            sets_col,
        ],
        None,
    )?;
    Ok((
        item.clone(),
        Arc::new(ListArray::try_new(item, OffsetBuffer::new(offs.into()), Arc::new(st), None)?),
    ))
}

pub(crate) async fn prune_frags_by_stats(
    cat: &crate::catalog::Catalog,
    t: fg_model::ids::TableId,
    preds: &[(String, u8, f64)],
    frags: &mut Vec<fg_model::record::File>,
) {
    use sqlx::Row;
    let Ok(rows) = sqlx::query("SELECT file_id, col, min_val, max_val FROM group_stats WHERE table_id = ?1")
        .bind(t)
        .fetch_all(cat.ve().pool())
        .await
    else {
        return;
    };
    let map: std::collections::HashMap<(u64, String), (f64, f64)> =
        rows.into_iter().map(|r| ((r.get::<i64, _>(0) as u64, r.get(1)), (r.get(2), r.get(3)))).collect();
    if map.is_empty() {
        return;
    }
    frags.retain(|f| {
        preds.iter().all(|(col, op, val)| {
            let Some(&(lo, hi)) = map.get(&(f.id.0, col.clone())) else { return true };
            match op {
                0 => *val >= lo && *val <= hi,
                1 => hi > *val,
                2 => hi >= *val,
                3 => lo < *val,
                4 => lo <= *val,
                _ => true,
            }
        })
    });
}
