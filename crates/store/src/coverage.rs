//! Coverage (redesign rule 9): per table, consumer and fragment, the effective key base of the
//! consumer's cells and a digest of the data files they were computed from. A run reads only
//! the fragments whose coverage is missing or differs from what the manifest gives now.

use std::collections::HashMap;

use fg_core::{Hasher, Key};
use fg_protocol::Covered;
use lance::Dataset;
use lance::table::format::Fragment;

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

/// Coverage rows of a table: (consumer, fragment) → (base, digest).
pub type Rows = HashMap<(String, u64), (String, String)>;

/// The fragments of `ds` some consumer has no current coverage for.
pub fn uncovered(ds: &Dataset, consumers: &[Consumer], rows: &Rows) -> Vec<Fragment> {
    ds.manifest()
        .fragments
        .iter()
        .filter(|f| {
            consumers.iter().any(|c| {
                let now = digest(ds, f, c).map(|d| (c.base.to_hex(), d));
                now.is_none() || rows.get(&(c.name.clone(), f.id)) != now.as_ref()
            })
        })
        .cloned()
        .collect()
}

/// The coverage rows of `fragments` in `ds` for each consumer.
pub fn covered(ds: &Dataset, consumers: &[Consumer], fragments: &[u64]) -> Vec<Covered> {
    let version = ds.version().version;
    let mut out = Vec::new();
    for f in ds.manifest().fragments.iter() {
        if !fragments.contains(&f.id) {
            continue;
        }
        for c in consumers {
            if let Some(digest) = digest(ds, f, c) {
                out.push(Covered {
                    consumer: c.name.clone(),
                    fragment: f.id,
                    base: c.base.to_hex(),
                    digest,
                    version,
                });
            }
        }
    }
    out
}

/// BLAKE3 (16 bytes, hex) over (parameter, field id, data file) for every field the consumer
/// reads, in parameter order, then its own fields. `None`: never covered (Lance overlays
/// change cells without changing the files that hold them).
fn digest(ds: &Dataset, f: &Fragment, c: &Consumer) -> Option<String> {
    if !f.overlays.is_empty() {
        return None;
    }
    let schema = ds.schema();
    let mut h = Hasher::new("fg-coverage");
    for (param, read) in &c.reads {
        h.field(param.as_bytes());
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
                        h.field(field.name.as_bytes());
                        subtree(field, &mut ids);
                    }
                }
            }
        }
        for id in ids {
            h.field(&id.to_le_bytes());
            h.field(file_of(f, id).unwrap_or("").as_bytes());
        }
    }
    if c.keeps_rows {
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
