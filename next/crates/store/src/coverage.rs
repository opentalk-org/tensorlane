//! Coverage (spec 5.36): per table, consumer and fragment, the base of the consumer's cells
//! and a digest of what they were computed from. Kept in coordinator memory, persisted in
//! the catalog `coverage` table; the uncovered sets are maintained at commit, so planning
//! reads O(uncovered), never O(fragments).

use std::collections::{BTreeMap, BTreeSet, HashMap};

use fg_core::{Hasher, Key};
use fg_protocol::{Covered, FragmentRef};
use lance::Dataset;
use lance_table::format::Fragment;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::commit::RewriteGroup;
use crate::tables::Head;
use crate::tables::compact::BLOCK_ROWS;

/// (coordinator memory, persisted in the catalog `coverage` table)
#[derive(Default)]
pub struct Coverage {
    /// (table, consumer) → fragment → its row
    rows: HashMap<(String, String), BTreeMap<u64, Covered>>,
    /// maintained at commit: (table, consumer) → fragments without a current row
    uncovered: HashMap<(String, String), BTreeSet<u64>>,
    /// plan gap: `carry` runs before the commit's fragment ids are known (a `RewriteGroup`
    /// names its new fragments by `FileRef`), so the carried rows wait here, keyed by
    /// (table, first data file of the new fragment), until `on_commit` sees that fragment
    /// in the head. Call `carry` before `on_commit` for the same commit.
    carried: HashMap<(String, String), Vec<Covered>>,
}

impl Coverage {
    pub fn load(rows: Vec<Covered>) -> Self {
        let mut c = Coverage::default();
        c.record(&rows);
        c
    }

    /// Clears all in-memory coverage rows for `table` (e.g. on `p.drop`).
    pub fn forget_table(&mut self, table: &str) {
        self.rows.retain(|(t, _), _| t != table);
        self.uncovered.retain(|(t, _), _| t != table);
        self.carried.retain(|(t, _), _| t != table);
    }

    /// Uncovered fragment ids of `(table, consumer)` among the table's current live `fragments`:
    /// any fragment absent from `rows` (e.g. after a restart or for a newly added op), marked
    /// uncovered, or covered under a different base / later version.
    pub fn uncovered(
        &self,
        table: &str,
        consumer: &str,
        base: &Key,
        version: u64,
        fragments: &[u64],
    ) -> Vec<u64> {
        let k = (table.to_string(), consumer.to_string());
        let unc = self.uncovered.get(&k);
        let rows = self.rows.get(&k);
        let hex = base.to_hex();
        let mut out = BTreeSet::new();
        for &f in fragments {
            let is_unc = unc.is_some_and(|u| u.contains(&f));
            let covered_here = !is_unc
                && rows
                    .and_then(|r| r.get(&f))
                    .is_some_and(|r| r.base == hex && r.version <= version);
            if !covered_here {
                out.insert(f);
            }
        }
        out.into_iter().collect()
    }

    /// Node-reported rows of committed parts; fragments with failed rows get no row (UD021).
    /// A row replaces only an older one. `Job` refs are resolved by the coordinator before
    /// (spec 5.36); one that reaches here is skipped.
    pub fn record(&mut self, rows: &[Covered]) {
        for r in rows {
            let FragmentRef::Id(f) = r.fragment else {
                tracing::warn!(table = %r.table, consumer = %r.consumer, "coverage row with an unresolved fragment ref");
                continue;
            };
            let k = (r.table.clone(), r.consumer.clone());
            let slot = self.rows.entry(k.clone()).or_default();
            if slot.get(&f).is_some_and(|old| old.version > r.version) {
                continue;
            }
            slot.insert(f, r.clone());
            if let Some(u) = self.uncovered.get_mut(&k) {
                u.remove(&f);
            }
        }
    }

    /// Compaction (UD024): stages carried coverage rows for a group's new fragments when every
    /// old fragment was covered under one base; `on_commit` promotes them (and removes the
    /// replaced old fragments) once the compaction commit actually lands. Call `abort_carry`
    /// if the compaction commit fails or is dropped.
    pub fn carry(&mut self, table: &str, rewrites: &[RewriteGroup]) {
        let consumers: Vec<String> = self
            .rows
            .keys()
            .chain(self.uncovered.keys())
            .filter(|(t, _)| t == table)
            .map(|(_, c)| c.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        for g in rewrites {
            let old: Vec<u64> = g.old.iter().map(|f| f.id).collect();
            for c in &consumers {
                let k = (table.to_string(), c.clone());
                let olds: Vec<Option<Covered>> = old
                    .iter()
                    .map(|f| {
                        let open = self.uncovered.get(&k).is_some_and(|u| u.contains(f));
                        let row = self.rows.get(&k).and_then(|r| r.get(f)).cloned();
                        if open { None } else { row }
                    })
                    .collect();
                let one_base = match olds.first() {
                    Some(Some(first)) => olds
                        .iter()
                        .all(|r| r.as_ref().is_some_and(|r| r.base == first.base)),
                    _ => false,
                };
                if one_base && let Some(Some(first)) = olds.first() {
                    for file in &g.new {
                        let Some(path) = file.files.first().map(|d| d.path.clone()) else {
                            continue;
                        };
                        self.carried
                            .entry((table.to_string(), path))
                            .or_default()
                            .push(first.clone());
                    }
                }
            }
        }
    }

    /// Discards staged carried rows when a compaction commit fails or is dropped before commit.
    pub fn abort_carry(&mut self, table: &str, rewrites: &[RewriteGroup]) {
        for g in rewrites {
            for file in &g.new {
                if let Some(path) = file.files.first().map(|d| d.path.clone()) {
                    self.carried.remove(&(table.to_string(), path));
                }
            }
        }
    }

    /// Drop rows of a table, one consumer or one column (UD040, UD043, UD049).
    pub fn remove(&mut self, table: &str, consumer: Option<&str>, column: Option<&str>) {
        let hit = |k: &(String, String)| {
            k.0 == table
                && consumer.is_none_or(|c| k.1 == c)
                && column.is_none_or(|c| k.1 == c || k.1.starts_with(&format!("{c}.")))
        };
        self.rows.retain(|k, _| !hit(k));
        self.uncovered.retain(|k, _| !hit(k));
        if consumer.is_none() && column.is_none() {
            self.carried.retain(|k, _| k.0 != table);
        }
    }

    /// Fragment digest for `spec`: identical to what `on_commit` computes (32 hex chars).
    pub fn digest(fragment: &Fragment, spec: &Spec) -> String {
        fragment_digest(fragment, spec)
    }

    /// spec 5.63: folds the consumer's `refresh:<op>` counter into a digest; 0 keeps it.
    pub fn refreshed(d: Key, refresh: u64) -> Key {
        if refresh == 0 {
            return d;
        }
        Hasher::new("fg-coverage-refresh")
            .field(&d.0)
            .field(&refresh.to_le_bytes())
            .finish()
    }

    /// After each commit of `table` (spec 6.14): re-digests the touched fragments for every
    /// consumer; a row whose digest still matches stays covered, others become uncovered;
    /// fragments gone from the head lose their rows; new fragments enter every set.
    /// plan gap: a consumer's `refresh:<op>` counter (5.63) is not known here; nodes report
    /// digests without it, and planning folds it in with `refreshed`.
    pub fn on_commit(&mut self, table: &str, head: &Head, touched: &[u64], consumers: &[Consumer]) {
        let manifest = head.dataset.manifest();
        let by_id: HashMap<u64, &Fragment> = manifest.fragments.iter().map(|f| (f.id, f)).collect();
        for c in consumers {
            let k = (table.to_string(), c.name.clone());
            let spec = c.spec(&head.dataset);
            for f in touched {
                let rows = self.rows.entry(k.clone()).or_default();
                let unc = self.uncovered.entry(k.clone()).or_default();
                let Some(frag) = by_id.get(f) else {
                    rows.remove(f);
                    unc.remove(f);
                    continue;
                };
                let now = fragment_digest(frag, &spec);
                let carried = frag.files.first().and_then(|d| {
                    self.carried
                        .get(&(table.to_string(), d.path.clone()))
                        .and_then(|v| v.iter().find(|r| r.consumer == c.name).cloned())
                });
                if let Some(mut r) = carried {
                    r.fragment = FragmentRef::Id(*f);
                    r.digest = now.clone();
                    r.version = head.version;
                    r.spec = serde_json::to_value(&spec).unwrap_or_default();
                    rows.insert(*f, r);
                    unc.remove(f);
                    continue;
                }
                match rows.get(f) {
                    Some(r) if r.digest == now => {
                        unc.remove(f);
                    }
                    _ => {
                        rows.remove(f);
                        unc.insert(*f);
                    }
                }
            }
        }
        for f in touched {
            if let Some(d) = by_id.get(f).and_then(|frag| frag.files.first()) {
                self.carried.remove(&(table.to_string(), d.path.clone()));
            }
        }
    }

    /// The rows of `touched` fragments of `table`, for the commit's catalog transaction:
    /// O(touched × consumers), never all rows of the table (dedup H23).
    pub fn rows_changed(&self, table: &str, touched: &[u64]) -> Vec<Covered> {
        let mut out = Vec::new();
        for ((t, _), rows) in &self.rows {
            if t != table {
                continue;
            }
            for f in touched {
                if let Some(r) = rows.get(f) {
                    out.push(r.clone());
                }
            }
        }
        out
    }
}

/// What one op reads of one table (kept, `S/coverage.rs:17-46`).
#[derive(Serialize, Deserialize)]
pub struct Consumer {
    /// The column (or reader) it writes.
    pub name: String,
    /// Its effective base: the call base plus everything else its keys hash.
    #[serde(with = "key_hex")]
    pub base: Key,
    /// What it reads, in parameter order: a label of the parameter and the fields.
    pub reads: Vec<(String, Read)>,
    /// It keeps rows (a view, a source arm, 1→N children): a deleted row uncovers it.
    pub keeps_rows: bool,
}

#[derive(Serialize, Deserialize)]
pub enum Read {
    /// A column, or a field of a struct column, with its whole subtree.
    Path(Vec<String>),
    /// The row's user columns (a table passed to a plain parameter), but these.
    Rows { except: Vec<String> },
}

/// A consumer's reads as Lance field ids: what a digest hashes.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Spec {
    pub reads: Vec<(String, Vec<i32>)>,
    pub keeps_rows: bool,
}

impl Consumer {
    pub fn spec(&self, ds: &Dataset) -> Spec {
        let schema = ds.schema();
        let reads = self
            .reads
            .iter()
            .map(|(param, read)| {
                let mut ids = Vec::new();
                match read {
                    Read::Path(path) => {
                        let parts: Vec<&str> = path.iter().map(String::as_str).collect();
                        if let Some(field) = parts
                            .first()
                            .and_then(|p| schema.field(p))
                            .and_then(|top| top.sub_field(&parts[1..]))
                        {
                            subtree(field, &mut ids);
                        }
                    }
                    Read::Rows { except } => {
                        for field in &schema.fields {
                            if !field.name.starts_with('_')
                                && !field.name.starts_with('~')
                                && !except.contains(&field.name)
                            {
                                subtree(field, &mut ids);
                            }
                        }
                    }
                }
                (param.clone(), ids)
            })
            .collect();
        Spec {
            reads,
            keeps_rows: self.keeps_rows,
        }
    }
}

mod key_hex {
    use super::*;

    pub fn serialize<S: Serializer>(k: &Key, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&k.to_hex())
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Key, D::Error> {
        let s = String::deserialize(d)?;
        Key::from_hex(&s).ok_or_else(|| serde::de::Error::custom("not a key"))
    }
}

/// One digest per `BLOCK_ROWS` block of the fragment.
fn block_digests(f: &Fragment, spec: &Spec) -> Vec<Key> {
    let rows = f.physical_rows.unwrap_or(0) as u64;
    let blocks = rows.div_ceil(BLOCK_ROWS).max(1);
    (0..blocks)
        .map(|b| block_digest(f, b as u32, spec))
        .collect()
}

fn block_digest(f: &Fragment, block: u32, spec: &Spec) -> Key {
    let mut h = Hasher::new("fg-coverage");
    h.field(&block.to_le_bytes());
    for (param, ids) in &spec.reads {
        h.field(param.as_bytes());
        for id in ids {
            h.field(&id.to_le_bytes());
            h.field(file_of(f, *id).unwrap_or("").as_bytes());
        }
    }
    if spec.keeps_rows {
        let deletions = f.deletion_file.as_ref().map(|d| {
            format!(
                "{}:{}:{}",
                d.read_version,
                d.id,
                d.num_deleted_rows.unwrap_or(0)
            )
        });
        h.field(deletions.unwrap_or_default().as_bytes());
    }
    h.finish()
}

/// The `Covered.digest` text of a fragment: its block digests hashed, 32 hex. Lance
/// overlays change cells without changing files: such a fragment never matches.
fn fragment_digest(f: &Fragment, spec: &Spec) -> String {
    if !f.overlays.is_empty() {
        return String::new();
    }
    let mut h = Hasher::new("fg-coverage-fragment");
    for d in block_digests(f, spec) {
        h.field(&d.0);
    }
    h.finish().to_hex()[..32].to_string()
}

fn subtree(field: &lance::datatypes::Field, ids: &mut Vec<i32>) {
    ids.push(field.id);
    for c in &field.children {
        subtree(c, ids);
    }
}

/// The data file holding field `id` in `f`: the last one listing it.
fn file_of(f: &Fragment, id: i32) -> Option<&str> {
    f.files
        .iter()
        .rev()
        .find(|d| d.fields.contains(&id))
        .map(|d| d.path.as_str())
}
