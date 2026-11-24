//! Coverage (redesign rule 9): per table, consumer and fragment, the effective key base of the
//! consumer's cells and a digest of the data files they were computed from. A run reads only
//! the fragments whose coverage is missing or differs from what the manifest gives now.

use std::collections::{BTreeMap, HashMap};

use fg_core::{Hasher, Key, Result};
use fg_protocol::Covered;
use lance::Dataset;
use lance::table::format::Fragment;
use serde::{Deserialize, Serialize};

use crate::catalog::Catalog;

/// What one consumer's cells in a fragment depend on.
pub struct Consumer {
    /// The column (or reader) it writes.
    pub name: String,
    /// Its effective base: the call base plus everything else its keys hash that is not
    /// read from the row.
    pub base: Key,
    /// What it reads, in parameter order: a label of the parameter and the fields.
    pub reads: Vec<(String, Read)>,
    /// It keeps rows (a view, a source arm, 1→N children): a deleted row uncovers the
    /// fragment. A cell column needs no cell for a deleted row.
    pub keeps_rows: bool,
}

pub enum Read {
    /// A column, or a field of a struct column, with its whole subtree.
    Path(Vec<String>),
    /// The row's user columns (a table passed to a plain parameter), but these.
    Rows { except: Vec<String> },
}

/// A consumer's reads as Lance field ids: what a digest hashes. The catalog keeps it beside
/// the consumer's rows, so compaction can carry them.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Spec {
    pub reads: Vec<(String, Vec<i32>)>,
    pub keeps_rows: bool,
}

/// Coverage rows of a table: (consumer, fragment) → (base, digest).
pub type Rows = HashMap<(String, u64), (String, String)>;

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
                        if let Some(field) = schema
                            .field(parts[0])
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

/// The fragments of `ds` some consumer has no current coverage for.
pub fn uncovered(ds: &Dataset, consumers: &[Consumer], rows: &Rows) -> Vec<Fragment> {
    let specs: Vec<(&Consumer, Spec)> = consumers.iter().map(|c| (c, c.spec(ds))).collect();
    ds.manifest()
        .fragments
        .iter()
        .filter(|f| {
            specs.iter().any(|(c, spec)| {
                let now = digest(f, spec).map(|d| (c.base.to_hex(), d));
                now.is_none() || rows.get(&(c.name.clone(), f.id)) != now.as_ref()
            })
        })
        .cloned()
        .collect()
}

/// The coverage rows of `fragments` in `ds` for each consumer.
pub fn covered(ds: &Dataset, consumers: &[Consumer], fragments: &[u64]) -> Vec<Covered> {
    let version = ds.version().version;
    let specs: BTreeMap<String, Spec> = consumers
        .iter()
        .map(|c| (c.name.clone(), c.spec(ds)))
        .collect();
    let mut out = Vec::new();
    for f in ds.manifest().fragments.iter() {
        if !fragments.contains(&f.id) {
            continue;
        }
        for c in consumers {
            if let Some(digest) = digest(f, &specs[&c.name]) {
                out.push(Covered {
                    consumer: c.name.clone(),
                    fragment: f.id,
                    base: c.base.to_hex(),
                    digest,
                    version,
                    spec: serde_json::to_string(&specs[&c.name]).unwrap_or_default(),
                });
            }
        }
    }
    out
}

/// Compaction rewrote `groups` (the fragments each task read, and the first data file of
/// each fragment it wrote) into `now`: a new fragment is covered for a consumer when every
/// fragment it came from was, under one base. The old rows go in the same transaction.
pub async fn carry(
    catalog: &Catalog,
    table: &str,
    now: &Dataset,
    groups: &[(Vec<Fragment>, Vec<String>)],
) -> Result<()> {
    let rows = catalog.coverage(table).await?;
    let specs = catalog.coverage_specs(table).await?;
    let version = now.version().version;
    let mut gone = Vec::new();
    let mut new = Vec::new();
    for (originals, written) in groups {
        gone.extend(originals.iter().map(|f| f.id));
        let made: Vec<&Fragment> = now
            .manifest()
            .fragments
            .iter()
            .filter(|f| f.files.first().is_some_and(|d| written.contains(&d.path)))
            .collect();
        for (consumer, spec) in &specs {
            let bases: Vec<Option<&String>> = originals
                .iter()
                .map(
                    |f| match (rows.get(&(consumer.clone(), f.id)), digest(f, spec)) {
                        (Some((base, d)), Some(now)) if *d == now => Some(base),
                        _ => None,
                    },
                )
                .collect();
            let Some(Some(base)) = bases.first() else {
                continue;
            };
            if bases.iter().any(|b| b != &Some(*base)) {
                continue;
            }
            for f in &made {
                if let Some(digest) = digest(f, spec) {
                    new.push(Covered {
                        consumer: consumer.clone(),
                        fragment: f.id,
                        base: (*base).clone(),
                        digest,
                        version,
                        spec: serde_json::to_string(spec).unwrap_or_default(),
                    });
                }
            }
        }
    }
    catalog.recover(table, &gone, &new).await
}

/// BLAKE3 (16 bytes, hex) over (parameter, field id, data file) for every field the consumer
/// reads, in parameter order, then its own fields. `None`: never covered (Lance overlays
/// change cells without changing the files that hold them).
fn digest(f: &Fragment, spec: &Spec) -> Option<String> {
    if !f.overlays.is_empty() {
        return None;
    }
    let mut h = Hasher::new("fg-coverage");
    for (param, ids) in &spec.reads {
        h.field(param.as_bytes());
        for id in ids {
            h.field(&id.to_le_bytes());
            h.field(file_of(f, *id).unwrap_or("").as_bytes());
        }
    }
    if spec.keeps_rows {
        let deletions = f
            .deletion_file
            .as_ref()
            .map(|d| format!("{}:{}", d.read_version, d.id));
        h.field(deletions.unwrap_or_default().as_bytes());
    }
    Some(h.finish().to_hex()[..32].to_string())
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
