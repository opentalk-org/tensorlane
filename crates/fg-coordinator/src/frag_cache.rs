//! Incremental per-table fragment run, schema, and single-row `_id` lookup cache.

use crate::catalog::Catalog;
use crate::tables::Run;
use arrow_schema::{Field, Schema};
use fg_model::Result;
use fg_model::formats::Row;
use fg_model::ids::{FileId, Key, TableId};
use fg_store::objstore::Store;
use std::collections::{HashMap, HashSet};
use std::sync::{Mutex, OnceLock};

struct FragCache {
    head: u64,
    runs: Vec<Run>,
    schema: Option<Schema>,
    singles: HashMap<Key, usize>,
    multis: Vec<usize>,
    indexed: usize,
    known_ids: Option<HashSet<Key>>,
}

type WrittenIds = HashMap<(String, TableId, FileId), Vec<Key>>;
static FRAG_CACHE: OnceLock<Mutex<HashMap<(String, String), FragCache>>> = OnceLock::new();
static WRITTEN_IDS: OnceLock<Mutex<WrittenIds>> = OnceLock::new();

pub(crate) fn stash_written_ids(store: &Store, t: TableId, fid: FileId, keys: Vec<Key>) {
    let mut g = WRITTEN_IDS.get_or_init(Default::default).lock().unwrap();
    if g.len() > 256 {
        g.clear();
    }
    g.insert((store.url().as_str().to_owned(), t, fid), keys);
}

pub(crate) fn invalidate_frag_cache(store: &Store, _t: TableId) {
    let url = store.url().as_str();
    FRAG_CACHE.get_or_init(Default::default).lock().unwrap().retain(|(u, _), _| u != url);
}

impl Catalog {
    async fn refresh_frag_cache(&self, store: &Store, t: TableId, h: u64) -> Result<()> {
        let key = (store.url().as_str().to_owned(), self.source_id(t));
        let cached_head = FRAG_CACHE.get_or_init(Default::default).lock().unwrap().get(&key).map(|c| c.head);
        if cached_head == Some(h) {
            return Ok(());
        }
        let files = self.files(t, h).await?;
        let mut runs = Vec::new();
        let mut schemas = Vec::new();
        let mut seen_json = HashSet::new();
        for f in files.iter().filter(|f| f.id == f.fragment && f.retired.is_none()) {
            let path =
                object_store::path::Path::from(fg_model::edge::group_path(crate::tables::file_group_key(f)));
            runs.push(Run { file: f.id, path, tail: f.tail_start..f.tail_end });
            if let Some(meta) = fg_store::ext_parquet::parse_ext(f) {
                schemas.push(fg_store::ext_parquet::table_schema(&meta)?.as_ref().clone());
            } else if let Some(json) = f.value_type.as_deref()
                && seen_json.insert(json)
                && let Ok(sc) = serde_json::from_str::<Schema>(json)
            {
                schemas.push(sc);
            }
        }
        if schemas.is_empty() {
            for f in files.iter().filter(|f| f.id == f.fragment && f.retired.is_none()) {
                if let Ok(b) = crate::tables::read_fragment_file(store, f).await {
                    schemas.push(b.schema().as_ref().clone());
                }
            }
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
        let key = (store.url().as_str().to_owned(), self.source_id(t));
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
        let key = (store.url().as_str().to_owned(), self.source_id(t));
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
    _t: fg_model::ids::TableId,
    preds: &[(String, u8, f64)],
    frags: &mut Vec<fg_model::record::File>,
) -> Result<()> {
    use sqlx::Row;
    let rows = sqlx::query("SELECT group_hash, edge_hash, min_val, max_val FROM group_stats")
        .fetch_all(cat.ve().pool())
        .await
        .map_err(|e| fg_model::Error::Failed(format!("prune_group_stats: {e}")))?;
    let map: std::collections::HashMap<(String, String), (f64, f64)> =
        rows.into_iter().map(|r| ((r.get(0), r.get(1)), (r.get(2), r.get(3)))).collect();
    if !map.is_empty() {
        frags.retain(|f| {
            let gh = crate::tables::file_group_key(f).to_string();
            preds.iter().all(|(col, op, val)| {
                let Some(&(lo, hi)) = map.get(&(gh.clone(), col.clone())) else { return true };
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
    Ok(())
}

pub(crate) async fn hydrate_from_sources(pool: &sqlx::SqlitePool) -> Result<crate::catalog_put::SessionMem> {
    use fg_model::ids::{FileId, Key};
    use fg_model::record::{File, Head, Table, TableKind, Version, VersionKind};
    use sqlx::Row;
    let mut mem = crate::catalog_put::SessionMem::default();
    let rows = sqlx::query(
        "SELECT source_id, seq, group_hash, row_count, ext_meta, del_seq FROM sources ORDER BY source_id, seq",
    )
    .fetch_all(pool)
    .await
    .map_err(|e| fg_model::Error::Failed(format!("hydrate_sources: {e}")))?;
    let (mut next_id, mut by_src) = (1u64, std::collections::BTreeMap::new());
    for r in rows {
        let (src, seq, gh, rc, ext_meta, del_seq): (String, u64, String, u64, Option<String>, u64) = (
            r.get(0),
            r.get::<i64, _>(1) as u64,
            r.get(2),
            r.get::<i64, _>(3) as u64,
            r.get(4),
            r.get::<i64, _>(5).max(0) as u64,
        );
        let tid = *by_src.entry(src.clone()).or_insert_with(|| {
            let id = TableId(next_id);
            next_id += 1;
            let is_sys = src.starts_with("fg.");
            mem.hydrated_kind.extend((!is_sys).then_some(id));
            mem.put_table(Table {
                id,
                name: src.clone(),
                kind: if is_sys { TableKind::System } else { TableKind::Editable },
                defined: crate::jobs::now(),
                project_id: 1,
                index_cols: "[]".into(),
                ..Default::default()
            });
            id
        });
        let fid = FileId(seq);
        let extra = match ext_meta.filter(|s| !s.is_empty()) {
            Some(em) => em,
            None => gh
                .parse::<Key>()
                .ok()
                .and_then(|k| {
                    serde_json::to_string(&[fg_model::part::TailRun {
                        map: fg_model::part::MapKind::Group(k),
                        range: 0..0,
                    }])
                    .ok()
                })
                .unwrap_or_else(|| "[]".into()),
        };
        mem.put_file(File {
            table_id: tid,
            id: fid,
            fragment: fid,
            column_name: None,
            op_key: None,
            value_type: None,
            version: 1,
            rows: rc,
            tail_start: 0,
            tail_end: 0,
            size: 0,
            retired: None,
            extra,
            span: String::new(),
        });
        let hv = mem.heads.get(&tid).map_or(1, |h| h.version).max(del_seq.max(1));
        mem.put_head(Head { table_id: tid, version: hv, lance: hv });
        mem.put_version(Version {
            table_id: tid,
            version: hv,
            job: None,
            committed: crate::jobs::now(),
            rows: rc,
            lance: hv,
            kind: VersionKind::Edit,
            round: None,
        });
    }
    FRAG_CACHE.get_or_init(Default::default).lock().unwrap().clear();
    WRITTEN_IDS.get_or_init(Default::default).lock().unwrap().clear();
    Ok(mem)
}

pub(crate) async fn refresh_from_sources(cat: &Catalog) -> Result<()> {
    let fresh = hydrate_from_sources(&cat.pool).await?;
    let mut mem = cat.mem.write().unwrap();
    for (id, t) in fresh.tables {
        let tid = match mem.tables.values().find(|x| x.name == t.name && x.dropped.is_none()).map(|x| x.id) {
            Some(existing) => existing,
            None => {
                mem.hydrated_kind.extend(fresh.hydrated_kind.get(&id).copied());
                mem.put_table(t);
                fresh.heads.get(&id).into_iter().for_each(|h| mem.put_head(h.clone()));
                fresh.versions.get(&id).into_iter().flatten().for_each(|v| mem.put_version(v.clone()));
                id
            }
        };
        let live: std::collections::BTreeSet<_> =
            fresh.files.values().filter(|f| f.table_id == id).map(|f| f.id).collect();
        mem.files.retain(|fid, f| f.table_id != tid || f.id != f.fragment || live.contains(fid));
        for f in fresh.files.values().filter(|f| f.table_id == id) {
            if !mem.files.contains_key(&f.id) {
                let mut f2 = f.clone();
                f2.table_id = tid;
                mem.put_file(f2);
            }
        }
    }
    Ok(())
}
