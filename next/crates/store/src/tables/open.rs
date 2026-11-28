//! Opening versions without listings or HEADs (spec 3.31, 3.36), version rows for restart
//! (spec 6.33), and the `Committed` manifest delta both ways.

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::Arc,
};

use arrow::array::{
    ArrayRef, Float64Array, RecordBatch, StringArray, TimestampMicrosecondArray, UInt64Array,
    new_null_array,
};
use arrow::datatypes::{DataType, Field as ArrowField, Schema as ArrowSchema, SchemaRef};
use bytes::Bytes;
use fg_core::{Error, Result};
use fg_protocol::{Body, BodyBuilder, CallRecord, Covered, InputHead, Retry};
use lance::Dataset;
use lance_table::{
    format::{Fragment, Manifest, pb},
    io::commit::ManifestNamingScheme,
};
use object_store::{ObjectStoreExt, path::Path};
use prost::Message;
use serde::de::DeserializeOwned;

use crate::catalog::db::{VersionFiles, VersionKind, VersionRow};
use crate::tables::{Head, Placed, Tables, builder_at};
use crate::{commit::Records, lance_err, layout::Store, store_err};

/// `Committed.fragments` (interfaces §2.2): a prost message wrapping Lance's protobufs.
#[derive(Clone, PartialEq, prost::Message)]
pub struct ManifestDelta {
    #[prost(uint64, repeated, tag = "1")]
    pub removed: Vec<u64>,
    #[prost(message, repeated, tag = "2")]
    pub fragments: Vec<pb::DataFragment>,
    #[prost(uint64, tag = "3")]
    pub manifest_size: u64,
    #[prost(bytes = "vec", optional, tag = "4")]
    pub index_section: Option<Vec<u8>>,
    #[prost(uint64, optional, tag = "5")]
    pub index_section_offset: Option<u64>,
    /// Minimal `pb::Manifest` carrying updated `fields` and `schema_metadata` when schema changed.
    #[prost(bytes = "vec", optional, tag = "6")]
    pub schema: Option<Vec<u8>>,
    /// `fg.pending_from` property (for `calls_recent` so `pending_records` works after `apply_delta`).
    #[prost(uint64, optional, tag = "7")]
    pub pending_from: Option<u64>,
}

/// One version as Lance lists it (gc, `fg.versions` fallback).
#[derive(Clone, Debug)]
pub struct VersionInfo {
    pub version: u64,
    pub manifest_size: u64,
}

/// Largest `Committed.fragments` delta; past it the node asks `head` (spec 3.31).
const MAX_DELTA: usize = 256 << 10;

impl Tables {
    /// The lease's `InputHead` → the dataset at that version, with no LIST, HEAD or GET:
    /// `know_size` of the manifest, its index section into the block cache, then
    /// `with_serialized_manifest`. `manifest` None (test mode) means the shared head.
    pub async fn open(&self, table: &str, at: &InputHead, body: &Body) -> Result<Dataset> {
        if let Some(h) = self.held(table).filter(|h| h.version == at.version) {
            return Ok(h.dataset);
        }
        let Some(m) = at.manifest else {
            return self.at(table, at.version, at.manifest_size).await;
        };
        let store = self.store_for(table)?;
        let section = at.index_section.map(|i| body.get(i)).transpose()?;
        let bytes = zstd::decode_all(body.get(m)?).map_err(Error::storage)?;
        let index_offset = pb::Manifest::decode(&bytes[..])
            .ok()
            .and_then(|pm| pm.index_section);
        prime(
            &store,
            &manifest_path(&store, &self.rel(table), at.version),
            at.manifest_size,
            index_offset,
            section,
        )?;
        let b = self
            .open_builder(&store, table)
            .await?
            .with_serialized_manifest(&bytes)
            .map_err(lance_err)?;
        let ds = b.load().await.map_err(lance_err)?;
        if store.local.is_none() {
            let rel = self.rel(table);
            for frag in ds.manifest().fragments.iter() {
                for df in &frag.files {
                    if let Some(sz) = df.file_size_bytes.get() {
                        let p = store.path(&format!("{rel}/data/{}", df.path));
                        store.cache.know_size(p.as_ref(), u64::from(sz));
                    }
                }
            }
        }
        Ok(ds)
    }

    /// LIST of `_versions/` → (version, manifest size), oldest first.
    pub async fn versions(&self, table: &str) -> Result<Vec<VersionInfo>> {
        let listed = listed(&*self.store_for(table)?, &self.rel(table)).await?;
        Ok(listed
            .into_iter()
            .map(|(version, _, manifest_size)| VersionInfo {
                version,
                manifest_size,
            })
            .collect())
    }

    /// Restart (spec 6.33): the versions after `after` as catalog rows (seq 0), each with its
    /// records and all its transaction properties. One LIST, then one parallel step of whole
    /// manifest GETs (the version `after` too, so the first row's files are a diff), then the
    /// sidecars in one step.
    pub async fn versions_since(
        &self,
        table: &str,
        after: u64,
    ) -> Result<Vec<(VersionRow, Option<Records>, BTreeMap<String, String>)>> {
        let store = self.store_for(table)?;
        let wanted: Vec<_> = listed(&store, &self.rel(table))
            .await?
            .into_iter()
            .filter(|(v, _, _)| *v >= after)
            .collect();
        let files = futures::future::try_join_all(
            wanted
                .iter()
                .map(|(_, p, size)| store.get_range(p, 0..*size)),
        )
        .await?;
        let mut prev: Option<Manifest> = None;
        let mut rows = Vec::new();
        for ((v, _, size), bytes) in wanted.iter().zip(files) {
            let (m, props) = decode_manifest_file(&bytes)?;
            if *v != after {
                rows.push((version_row(table, prev.as_ref(), &m, &props, *size)?, props));
            }
            prev = Some(m);
        }
        futures::future::try_join_all(rows.into_iter().map(|(row, props)| async move {
            Ok::<_, Error>((row, self.records_of(table, &props).await?, props))
        }))
        .await
    }

    /// A version of known manifest size: `know_size`, then open (1 ranged GET of the whole
    /// manifest, no HEAD). `VersionGone` only for a version absent from the version list;
    /// any other load error is `Storage` with Lance's text (spec 5.65).
    pub async fn at(&self, table: &str, version: u64, manifest_size: u64) -> Result<Dataset> {
        if let Some(h) = self.held(table).filter(|h| h.version == version) {
            return Ok(h.dataset);
        }
        let store = self.store_for(table)?;
        if manifest_size > 0 {
            store.cache.know_size(
                manifest_path(&store, &self.rel(table), version).as_ref(),
                manifest_size,
            );
        }
        let r = self
            .open_builder(&store, table)
            .await?
            .with_version(version)
            .load()
            .await;
        let e = match r {
            Ok(ds) => return Ok(ds),
            Err(e) => e,
        };
        let listed = self.versions(table).await.unwrap_or_default();
        Err(if listed.iter().any(|v| v.version == version) {
            lance_err(e)
        } else {
            Error::VersionGone(format!("{table} version {version}"))
        })
    }

    /// Coordinator: the `InputHead` of `head` for a lease or a `head` reply: the manifest
    /// filtered to `fragments` (None: all), zstd, as a body row; the index section bytes;
    /// inline `rows` when given.
    // plan gap: `Tables` has no test-mode flag, so the manifest is always sent; in test mode
    // `open` finds the shared head at that version first and never decodes it.
    pub fn input_head(
        &self,
        head: &Head,
        fragments: Option<&[u64]>,
        rows: Option<&RecordBatch>,
        body: &mut BodyBuilder,
    ) -> Result<InputHead> {
        let mut filtered = pb::Manifest::from(head.dataset.manifest());
        if let Some(keep) = fragments.map(|k| k.iter().copied().collect::<BTreeSet<u64>>()) {
            filtered.fragments.retain(|f| keep.contains(&f.id));
        }
        let manifest = Some(
            body.push(zstd::encode_all(&filtered.encode_to_vec()[..], 3).map_err(Error::storage)?),
        );
        let index_section = index_section_slice(head).map(|(_, s)| body.push(s));
        let rows = rows
            .map(fg_protocol::ipc_bytes)
            .transpose()?
            .map(|r| body.push(r));
        Ok(InputHead {
            version: head.version,
            manifest,
            manifest_size: manifest_size(head),
            index_section,
            rows,
        })
    }

    /// The `_fg/records/<version>.json` sidecar of a version (spec 5.49 `fg.records`); `path`
    /// relative to the table's directory, or to the store root.
    pub async fn read_records(&self, table: &str, path: &str) -> Result<Records> {
        let store = self.store_for(table)?;
        let rel = self.rel(table);
        let full = if path.starts_with(&rel) {
            path.to_string()
        } else {
            format!("{rel}/{}", path.trim_start_matches('/'))
        };
        let bytes = get_whole(&store, &store.path(&full)).await?;
        serde_json::from_slice(
            &bytes.ok_or_else(|| Error::NotFound(format!("records sidecar {full}")))?,
        )
        .map_err(Error::storage)
    }

    /// Reader side of `Committed.fragments`: the delta applied by fragment id to the head's
    /// manifest, encoded once and opened with `with_serialized_manifest`; 0 requests.
    pub async fn apply_delta(&self, head: &Head, version: u64, delta: &[u8]) -> Result<Head> {
        if head.version + 1 != version {
            return Err(Error::Storage(format!(
                "delta to version {version} does not apply to the head at {}",
                head.version
            )));
        }
        let d = ManifestDelta::decode(&zstd::decode_all(delta).map_err(Error::storage)?[..])
            .map_err(Error::storage)?;
        let mut m = head.dataset.manifest().clone();
        let mut frags: BTreeMap<u64, Fragment> =
            m.fragments.iter().map(|f| (f.id, f.clone())).collect();
        if let Some(id) = d.removed.iter().find(|id| frags.remove(*id).is_none()) {
            return Err(Error::Storage(format!(
                "delta removes fragment {id}, which the head lacks"
            )));
        }
        let added = d
            .fragments
            .into_iter()
            .map(Fragment::try_from)
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(lance_err)?;
        frags.extend(added.into_iter().map(|f| (f.id, f)));
        let mut schema_changed = false;
        if let Some(sb) = d.schema {
            let sm = Manifest::try_from(pb::Manifest::decode(&sb[..]).map_err(Error::storage)?)
                .map_err(lance_err)?;
            m.schema = sm.schema;
            schema_changed = true;
        }
        m.max_fragment_id = m.max_fragment_id.max(frags.keys().max().map(|i| *i as u32));
        m.fragments = Arc::new(frags.into_values().collect());
        m.version = version;
        m.transaction_section = None;
        let (store, rel) = self.store_of_uri(head.dataset.uri());
        m.index_section = prime(
            &store,
            &manifest_path(&store, &rel, version),
            d.manifest_size,
            d.index_section_offset,
            d.index_section.as_deref(),
        )?;
        let bytes = pb::Manifest::from(&m).encode_to_vec();
        let b = builder_at(&store, head.dataset.uri())
            .await?
            .with_serialized_manifest(&bytes)
            .map_err(lance_err)?;
        let ds = b.load().await.map_err(lance_err)?;
        if let Some(pf) = d.pending_from {
            let mut pf_map = PENDING_FROM.lock();
            if pf_map.len() > 256 {
                pf_map.clear();
            }
            pf_map.insert((head.dataset.uri().to_string(), version), pf);
        }
        let (schema, rows) = (arrow_schema(ds.schema()), live_rows(ds.manifest()));
        Ok(Head {
            version,
            manifest: Bytes::new(),
            schema,
            schema_version: if schema_changed {
                version
            } else {
                head.schema_version
            },
            rows,
            dataset: ds,
        })
    }

    /// In a process that got no `Committed` for `calls_recent`: the pending records named by
    /// the head's `fg.pending_from` manifests (spec 5.50, 5.62), as `fg.calls` rows; cached
    /// by `calls_recent` version. ≤ 32 GETs once per version, then 0.
    pub async fn pending_records(&self, calls_recent: &Head) -> Result<RecordBatch> {
        let (uri, version) = (calls_recent.dataset.uri().to_string(), calls_recent.version);
        if let Some((_, _, b)) = PENDING
            .lock()
            .as_ref()
            .filter(|(u, v, _)| *u == uri && *v == version)
        {
            return Ok(b.clone());
        }
        let pending_from = if !calls_recent.manifest.is_empty() {
            decode_manifest_file(&calls_recent.manifest)?
                .1
                .get("fg.pending_from")
                .and_then(|v| v.parse::<u64>().ok())
        } else if let Some(pf) = PENDING_FROM.lock().get(&(uri.clone(), version)).copied() {
            Some(pf)
        } else {
            let store = self.store_for("calls_recent")?;
            let p = manifest_path(&store, &self.rel("calls_recent"), version);
            let bytes = match calls_recent.dataset.manifest_location().size {
                Some(sz) if sz > 0 => Some(store.get_range(&p, 0..sz).await?),
                _ => get_whole(&store, &p).await?,
            };
            bytes
                .as_deref()
                .map(decode_manifest_file)
                .transpose()?
                .and_then(|(_, props)| {
                    props
                        .get("fg.pending_from")
                        .and_then(|v| v.parse::<u64>().ok())
                })
        };
        let mut records: Vec<(CallRecord, i64)> = Vec::new();
        if let Some(from) = pending_from {
            let store = self.store_for("calls_recent")?;
            let listed = listed(&store, &self.rel("calls_recent")).await?;
            let wanted: Vec<_> = listed
                .into_iter()
                .filter(|(v, _, _)| (from..=version).contains(v))
                .collect();
            let files = futures::future::try_join_all(
                wanted
                    .iter()
                    .map(|(_, p, size)| store.get_range(p, 0..*size)),
            )
            .await?;
            let decoded = files
                .iter()
                .map(|b| decode_manifest_file(b))
                .collect::<Result<Vec<_>>>()?;
            let found = futures::future::try_join_all(
                decoded
                    .iter()
                    .map(|(_, p)| self.records_of("calls_recent", p)),
            )
            .await?;
            for ((m, _), r) in decoded.iter().zip(found) {
                let ts = (m.timestamp_nanos / 1000) as i64;
                if let Some(r) = r {
                    records.extend(r.calls.into_iter().map(|c| (c, ts)));
                }
            }
        }
        let batch = call_rows(&records)?;
        *PENDING.lock() = Some((uri, version, batch.clone()));
        Ok(batch)
    }

    /// A version's records: its `fg.records` sidecar when named, else `fg.calls`/`fg.covered`.
    async fn records_of(
        &self,
        table: &str,
        props: &BTreeMap<String, String>,
    ) -> Result<Option<Records>> {
        let Some(p) = props.get("fg.records") else {
            return parse_records(props);
        };
        Ok(Some(self.read_records(table, p).await?))
    }

    /// The store and table directory (relative to its root) of a dataset URI.
    fn store_of_uri(&self, uri: &str) -> (Arc<Store>, String) {
        let placed = self.placed.read();
        let mut stores = placed
            .values()
            .filter_map(|p| if let Placed::In(s) = p { Some(s) } else { None })
            .chain([&self.store]);
        let rel = |s: &Arc<Store>| {
            Some((
                s.clone(),
                uri.strip_prefix(s.root.trim_end_matches('/'))?
                    .trim_start_matches('/')
                    .to_string(),
            ))
        };
        stores
            .find_map(rel)
            .unwrap_or_else(|| (self.store.clone(), uri.to_string()))
    }
}

// plan gap: `pending_records` is "cached by `calls_recent` version" with no cache field in
// `Tables`; one process-wide entry (the latest asked) serves it.
static PENDING: parking_lot::Mutex<Option<(String, u64, RecordBatch)>> =
    parking_lot::Mutex::new(None);
static PENDING_FROM: std::sync::LazyLock<parking_lot::Mutex<HashMap<(String, u64), u64>>> =
    std::sync::LazyLock::new(Default::default);

/// Serialized `pb::DataFragment` for one fragment of `head` (for `YieldPoint.fragment`).
pub fn fragment_entry(head: &Head, fragment_id: u64) -> Option<Vec<u8>> {
    let frag = head
        .dataset
        .manifest()
        .fragments
        .iter()
        .find(|f| f.id == fragment_id)?;
    Some(pb::DataFragment::from(frag).encode_to_vec())
}

/// Coordinator side, after a commit: the zstd delta from `old` to `new` (both from
/// `Head.dataset.manifest()`, no decode); None past 256 KiB (the node then asks `head`).
pub fn manifest_delta(old: &Head, new: &Head) -> Result<Option<Bytes>> {
    let (om, nm) = (old.dataset.manifest(), new.dataset.manifest());
    let old_by: HashMap<u64, &Fragment> = om.fragments.iter().map(|f| (f.id, f)).collect();
    let new_ids: BTreeSet<u64> = nm.fragments.iter().map(|f| f.id).collect();
    let removed = om
        .fragments
        .iter()
        .map(|f| f.id)
        .filter(|id| !new_ids.contains(id))
        .collect();
    let fragments = nm
        .fragments
        .iter()
        .filter(|f| old_by.get(&f.id) != Some(f))
        .map(pb::DataFragment::from)
        .collect();
    let (index_section_offset, index_section) = match index_section_slice(new) {
        Some((off, bytes)) => (Some(off as u64), Some(bytes.to_vec())),
        None => (None, None),
    };
    let schema = (om.schema != nm.schema).then(|| {
        let mut sm = pb::Manifest::from(nm);
        sm.fragments.clear();
        sm.encode_to_vec()
    });
    let pending_from = (!new.manifest.is_empty())
        .then(|| decode_manifest_file(&new.manifest).ok())
        .flatten()
        .and_then(|(_, props)| {
            props
                .get("fg.pending_from")
                .and_then(|v| v.parse::<u64>().ok())
        });
    let d = ManifestDelta {
        removed,
        fragments,
        manifest_size: manifest_size(new),
        index_section,
        index_section_offset,
        schema,
        pending_from,
    };
    let bytes = zstd::encode_all(&d.encode_to_vec()[..], 3).map_err(Error::storage)?;
    Ok((bytes.len() <= MAX_DELTA).then(|| Bytes::from(bytes)))
}

// ---- private

/// The index section of a head's manifest file (`u32 len ‖ pb::IndexSection`) and its offset.
/// Lance writes `index_section` at offset 0 (before transaction and manifest), so slicing
/// only `[pos .. pos + 4 + len]` keeps deltas and `InputHead` compact instead of copying
/// the entire manifest file.
fn index_section_slice(head: &Head) -> Option<(usize, Bytes)> {
    let pos = head.dataset.manifest().index_section?;
    let len_end = pos.checked_add(4)?;
    let len_bytes: [u8; 4] = head.manifest.get(pos..len_end)?.try_into().ok()?;
    let len = u32::from_le_bytes(len_bytes) as usize;
    let end = len_end.checked_add(len)?;
    (end <= head.manifest.len()).then(|| (pos, head.manifest.slice(pos..end)))
}

/// `know_size` of the manifest at `mpath`, and its index section into the block cache at its
/// actual file offset; returns the section's offset.
fn prime(
    store: &Store,
    mpath: &Path,
    size: u64,
    offset: Option<u64>,
    section: Option<&[u8]>,
) -> Result<Option<usize>> {
    store.cache.know_size(mpath.as_ref(), size);
    let Some(section) = section else {
        return Ok(None);
    };
    let off = offset.unwrap_or(0);
    store.cache.put_range(mpath.as_ref(), off, section)?;
    Ok(Some(off as usize))
}

/// A JSON transaction property, None when absent.
fn json<T: DeserializeOwned>(props: &BTreeMap<String, String>, key: &str) -> Result<Option<T>> {
    props
        .get(key)
        .map(|j| serde_json::from_str(j))
        .transpose()
        .map_err(Error::storage)
}

/// `fg.calls` / `fg.covered` of a transaction (spec 5.49); None when it carries neither.
fn parse_records(props: &BTreeMap<String, String>) -> Result<Option<Records>> {
    let (calls, covered) = (
        json::<Vec<CallRecord>>(props, "fg.calls")?,
        json::<Vec<Covered>>(props, "fg.covered")?,
    );
    let any = calls.is_some() || covered.is_some();
    Ok(any.then(|| Records {
        calls: calls.unwrap_or_default(),
        covered: covered.unwrap_or_default(),
    }))
}

/// One `table_versions` row of `m` (seq 0): `fg.kind`, `fg.jobs`, the files diff against
/// `prev` (None: every file is added).
// changed (private): `prev` is an Option, for a first version with no earlier manifest;
// `manifest_size` is passed in.
fn version_row(
    table: &str,
    prev: Option<&Manifest>,
    m: &Manifest,
    props: &BTreeMap<String, String>,
    manifest_size: u64,
) -> Result<VersionRow> {
    let (cur, old) = (files_of(m), prev.map(files_of).unwrap_or_default());
    let files = VersionFiles {
        added: cur.difference(&old).cloned().collect(),
        removed: old.difference(&cur).cloned().collect(),
    };
    let jobs: Vec<String> = json(props, "fg.jobs")?.unwrap_or_default();
    // plan gap: a version Fieldgraph did not commit (no `fg.kind`, e.g. `declare`'s create)
    // is recorded as `declare`.
    let kind = props
        .get("fg.kind")
        .and_then(|k| VersionKind::parse(k))
        .unwrap_or(VersionKind::Declare);
    Ok(VersionRow {
        table: table.to_string(),
        seq: 0,
        version: m.version,
        jobs,
        kind,
        rows: live_rows(m),
        time: (m.timestamp_nanos / 1000) as i64,
        columns: written_columns(prev, m),
        files,
        manifest_size,
    })
}

/// Data files (`data/<f>`) and deletion files of a manifest, relative to the table dir.
fn files_of(m: &Manifest) -> BTreeSet<String> {
    let data = m
        .fragments
        .iter()
        .flat_map(|f| f.files.iter().map(|d| format!("data/{}", d.path)));
    let del = |f: &Fragment| {
        Some(lance_table::io::deletion::relative_deletion_file_path(
            f.id,
            f.deletion_file.as_ref()?,
        ))
    };
    data.chain(m.fragments.iter().filter_map(del)).collect()
}

/// The user columns whose cells the version wrote when it added only op files; empty when
/// it added a base file (rows, the `table_versions.columns` meaning of today).
fn written_columns(prev: Option<&Manifest>, m: &Manifest) -> Vec<String> {
    let old: BTreeSet<&str> = prev
        .map(|p| {
            p.fragments
                .iter()
                .flat_map(|f| f.files.iter().map(|d| d.path.as_str()))
                .collect()
        })
        .unwrap_or_default();
    let added: Vec<_> = m
        .fragments
        .iter()
        .flat_map(|f| f.files.iter())
        .filter(|d| !old.contains(d.path.as_str()))
        .collect();
    let id_field = m.schema.field("_id").map(|f| f.id);
    if added
        .iter()
        .any(|d| id_field.is_some_and(|i| d.fields.contains(&i)))
    {
        return Vec::new();
    }
    let ids: BTreeSet<i32> = added
        .iter()
        .flat_map(|d| d.fields.iter().copied())
        .collect();
    m.schema
        .fields
        .iter()
        .filter(|f| ids.contains(&f.id) && !f.name.starts_with('_'))
        .map(|f| f.name.clone())
        .collect()
}

/// The manifest and the inline transaction's properties of a whole manifest file:
/// `… ‖ u32 len ‖ pb::Manifest ‖ i64 manifest_pos ‖ u16 ‖ u16 ‖ "LANC"`; the transaction
/// section is `u32 len ‖ pb::Transaction` at `transaction_section`.
pub(crate) fn decode_manifest_file(b: &[u8]) -> Result<(Manifest, BTreeMap<String, String>)> {
    let bad = || Error::Storage("not a Lance manifest file".to_string());
    let n = b.len();
    if n < 20 || &b[n - 4..] != lance_table::format::MAGIC {
        return Err(bad());
    }
    let pos = i64::from_le_bytes(b[n - 16..n - 8].try_into().map_err(|_| bad())?) as usize;
    let message = |at: usize| -> Result<&[u8]> {
        let len_end = at.checked_add(4).filter(|e| *e <= n).ok_or_else(bad)?;
        let len = u32::from_le_bytes(b[at..len_end].try_into().map_err(|_| bad())?) as usize;
        b.get(len_end..len_end + len).ok_or_else(bad)
    };
    let m = Manifest::try_from(pb::Manifest::decode(message(pos)?).map_err(Error::storage)?)
        .map_err(lance_err)?;
    let tx = m
        .transaction_section
        .map(|t| pb::Transaction::decode(message(t)?).map_err(Error::storage))
        .transpose()?;
    Ok((
        m,
        tx.map(|t| t.transaction_properties.into_iter().collect())
            .unwrap_or_default(),
    ))
}

/// Index segment UUIDs decoded directly from a whole manifest file's `index_section` bytes
/// (0 extra object-store GETs).
pub(crate) fn decode_manifest_indices(b: &[u8], m: &Manifest) -> Vec<String> {
    let Some(pos) = m.index_section else {
        return Vec::new();
    };
    let Some(len_end) = pos.checked_add(4).filter(|e| *e <= b.len()) else {
        return Vec::new();
    };
    let Ok(len_bytes) = <[u8; 4]>::try_from(&b[pos..len_end]) else {
        return Vec::new();
    };
    let len = u32::from_le_bytes(len_bytes) as usize;
    let Some(slice) = b.get(len_end..len_end.saturating_add(len)) else {
        return Vec::new();
    };
    let Ok(sec) = pb::IndexSection::decode(slice) else {
        return Vec::new();
    };
    sec.indices
        .into_iter()
        .filter_map(|idx| lance_table::format::IndexMetadata::try_from(idx).ok())
        .map(|meta| meta.uuid.to_string())
        .collect()
}

/// V2 path of `version`'s manifest of the table at `rel`.
fn manifest_path(store: &Store, rel: &str, version: u64) -> Path {
    ManifestNamingScheme::V2.manifest_path(&store.path(rel), version)
}

/// `_versions/` of the table at `rel`: (version, path, size), oldest first.
async fn listed(store: &Store, rel: &str) -> Result<Vec<(u64, Path, u64)>> {
    let metas = store.list(&store.path(&format!("{rel}/_versions"))).await?;
    let mut out: Vec<(u64, Path, u64)> = metas
        .into_iter()
        .filter_map(|o| {
            let name = o.location.filename()?.to_string();
            let v = ManifestNamingScheme::detect_scheme(&name)?.parse_version(&name)?;
            (!lance_table::format::is_detached_version(v)).then_some((v, o.location, o.size))
        })
        .collect();
    out.sort_by_key(|(v, _, _)| *v);
    Ok(out)
}

/// The manifest file's size: its bytes when held, else the location Lance opened.
fn manifest_size(head: &Head) -> u64 {
    if head.manifest.is_empty() {
        head.dataset.manifest_location().size.unwrap_or(0)
    } else {
        head.manifest.len() as u64
    }
}

/// One whole object of unknown size, None when absent.
// plan gap: `Store` has no whole-object GET of an unknown size (tags, sidecars); one GET on
// the raw client under the `STORE` retry.
pub(crate) async fn get_whole(store: &Store, path: &Path) -> Result<Option<Bytes>> {
    Retry::STORE
        .run(|| {
            Box::pin(async move {
                match store.object_store.get(path).await {
                    Ok(r) => r.bytes().await.map(Some).map_err(store_err),
                    Err(object_store::Error::NotFound { .. }) => Ok(None),
                    Err(e) => Err(store_err(e)),
                }
            })
        })
        .await
}

/// The Arrow schema of a Lance schema, with each field's id as `lance:field_id` metadata at
/// every depth.
pub(crate) fn arrow_schema(s: &lance_core::datatypes::Schema) -> SchemaRef {
    Arc::new(ArrowSchema::new_with_metadata(
        s.fields.iter().map(arrow_field).collect::<Vec<_>>(),
        s.metadata.clone(),
    ))
}

fn arrow_field(f: &lance_core::datatypes::Field) -> ArrowField {
    let base = ArrowField::from(f);
    let child = || Arc::new(arrow_field(&f.children[0]));
    let dt = match base.data_type() {
        DataType::Struct(_) => DataType::Struct(f.children.iter().map(arrow_field).collect()),
        DataType::List(_) if f.children.len() == 1 => DataType::List(child()),
        DataType::LargeList(_) if f.children.len() == 1 => DataType::LargeList(child()),
        other => other.clone(),
    };
    let mut meta = base.metadata().clone();
    meta.insert(
        lance_core::datatypes::LANCE_FIELD_ID_KEY.to_string(),
        f.id.to_string(),
    );
    base.with_data_type(dt).with_metadata(meta)
}

/// Live rows of a manifest (deleted rows excluded).
pub(crate) fn live_rows(m: &Manifest) -> u64 {
    m.fragments
        .iter()
        .map(|f| f.num_rows().unwrap_or(0) as u64)
        .sum()
}

/// `fg.calls` rows of call records, in `system::calls_schema()`: the columns a record
/// holds by name (all of the schema's own types), the rest NULL.
// plan gap: no plan item turns `CallRecord`s into `fg.calls` rows; matched by column name.
fn call_rows(records: &[(CallRecord, i64)]) -> Result<RecordBatch> {
    let schema = crate::system::calls_schema();
    let text = |f: fn(&CallRecord) -> Option<String>| -> ArrayRef {
        Arc::new(StringArray::from_iter(records.iter().map(|(r, _)| f(r))))
    };
    let num = |f: fn(&CallRecord) -> u64| -> ArrayRef {
        Arc::new(UInt64Array::from_iter_values(
            records.iter().map(|(r, _)| f(r)),
        ))
    };
    let ts = || -> ArrayRef {
        Arc::new(
            TimestampMicrosecondArray::from_iter_values(records.iter().map(|(_, t)| *t))
                .with_timezone("UTC"),
        )
    };
    let cols = schema
        .fields()
        .iter()
        .map(|field| match field.name().as_str() {
            "id" => text(|r| Some(r.id.clone())),
            "job" => text(|r| Some(r.job_id.clone())),
            "op" => text(|r| Some(r.op.clone())),
            "call_key" => text(|r| Some(r.call_key.to_hex())),
            "started" | "finished" => ts(),
            "status" => text(|r| Some(r.status.as_str().to_string())),
            "cursor" => text(|r| r.cursor.clone()),
            "rows_out" => num(|r| r.rows_out),
            "rows_cached" => num(|r| r.rows_cached),
            "gpu_seconds" => Arc::new(Float64Array::from_iter_values(
                records.iter().map(|(r, _)| r.gpu_seconds),
            )) as ArrayRef,
            _ => new_null_array(field.data_type(), records.len()),
        });
    let cols = cols.collect();
    RecordBatch::try_new(schema, cols).map_err(Error::storage)
}
