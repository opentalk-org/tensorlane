//! Root IDs for `external` declarations and data files, recorded in `tl.lock`.
//! Declarations are keyed `file.tlane:name`; data files by their repository
//! path or URL. Neither key enters lineage: only the ID does.
//!
//! An editable root's lineage is its root ID, never its file or name. Updating
//! the lock keeps an ID for an unchanged declaration, for one that moved to
//! another file, and when exactly one other declaration with an equal schema
//! disappears as one appears.
//! Any other new declaration gets a new ID and starts empty. New IDs come from the caller:
//! they never derive from the declaration alone, so a deleted and redeclared
//! root never silently inherits the old rows.
mod fingerprint;

use super::project_at;
use crate::{Map, Result, key, leaf::Sources, syntax::Item};
use fingerprint::Types;
use tl_core::{Hash, digest, invalid};
use tl_source::{Root, Vfs};

/// The current root project's `external` declarations and schema fingerprints.
fn declarations(vfs: &dyn Vfs) -> Result<Map<String, Hash>> {
    let mut found = Map::new();
    let mut types = Types::new(vfs);
    for path in vfs.paths().into_iter().filter(|p| p.ends_with(".tlane") && !p.starts_with('@')) {
        for item in types.items(&path)? {
            if let Item::External(name, schema) = item {
                found.insert(key(&path, &name), types.fingerprint(&path, &schema)?);
            }
        }
    }
    Ok(found)
}

/// Assign every declaration its ID, preserving existing IDs where allowed.
pub fn allocate_roots(
    vfs: &dyn Vfs,
    prior: &Map<String, Root>,
    fresh: &mut dyn FnMut(&str) -> Hash,
) -> Result<Map<String, Root>> {
    let current = declarations(vfs)?;
    // Data-file roots are allocated from the compiled graph by `allocate_files`.
    let mut roots: Map<String, Root> =
        prior.iter().filter(|(k, _)| !declared(k)).map(|(k, r)| (k.clone(), r.clone())).collect();
    let prior: Map<String, Root> =
        prior.iter().filter(|(k, _)| declared(k)).map(|(k, r)| (k.clone(), r.clone())).collect();
    let prior = &prior;
    let mut added = Vec::new();
    for (name, schema) in &current {
        match prior.get(name) {
            Some(root) => {
                roots.insert(name.clone(), Root { id: root.id.clone(), schema: schema.clone() });
            }
            None => added.push((name, schema)),
        }
    }
    let mut vanished: Vec<_> = prior.iter().filter(|(name, _)| !current.contains_key(*name)).collect();
    // A moved table keeps its name. Pair those first, or two tables of one
    // type that trade files would also trade their rows.
    for same_name in [true, false] {
        let pairs = |old: (&String, &Root), new: (&String, &Hash)| {
            old.1.schema == *new.1 && (!same_name || crate::split(old.0).1 == crate::split(new.0).1)
        };
        let swaps: Vec<_> = added
            .iter()
            .filter_map(|&new| {
                let mut from = vanished.iter().filter(|old| pairs(**old, new));
                let (old, None) = (*from.next()?, from.next()) else { return None };
                (added.iter().filter(|other| pairs(old, **other)).count() == 1).then_some((old, new))
            })
            .collect();
        for (old, new) in swaps {
            roots.insert(new.0.clone(), Root { id: old.1.id.clone(), schema: new.1.clone() });
            vanished.retain(|other| other.0 != old.0);
            added.retain(|other| other.0 != new.0);
        }
    }
    for (name, schema) in added {
        roots.insert(name.clone(), Root { id: fresh(name), schema: schema.clone() });
    }
    Ok(roots)
}

fn declared(key: &str) -> bool {
    key.contains(".tlane:")
}

/// Assign every data file read by the root project its ID. A file keeps its
/// ID while its path does; a moved file keeps it when exactly one vanished
/// file has equal content, or when one file vanished and one appeared.
pub fn allocate_files(
    vfs: &dyn Vfs,
    files: &crate::Set<String>,
    prior: &Map<String, Root>,
    fresh: &mut dyn FnMut(&str) -> Hash,
) -> Result<Map<String, Root>> {
    let mut roots: Map<String, Root> =
        prior.iter().filter(|(k, _)| declared(k)).map(|(k, r)| (k.clone(), r.clone())).collect();
    let mut fresh_files = Vec::new();
    for uri in files {
        // Content only matches a moved file to its old ID. A file not yet
        // written still needs an ID; it starts empty, like a new declaration.
        let content = match (tl_core::repo_path(uri), vfs.read(uri)) {
            (Ok(_), Ok(bytes)) => digest("root-file-v1", [bytes]),
            _ => digest("root-url-v1", [uri]),
        };
        match prior.get(uri) {
            Some(root) => _ = roots.insert(uri.clone(), Root { id: root.id.clone(), schema: content }),
            None => fresh_files.push((uri, content)),
        }
    }
    let vanished: Vec<_> = prior.iter().filter(|(k, _)| !declared(k) && !files.contains(*k)).collect();
    let single_swap = vanished.len() == 1 && fresh_files.len() == 1;
    for (uri, content) in fresh_files.iter().cloned() {
        let equal: Vec<_> = vanished.iter().filter(|(_, r)| r.schema == content).collect();
        let rivals = fresh_files.iter().filter(|(_, c)| *c == content).count();
        let id = match equal.as_slice() {
            [(_, old)] if rivals == 1 => old.id.clone(),
            _ if single_swap => vanished[0].1.id.clone(),
            _ => fresh(uri),
        };
        roots.insert(uri.clone(), Root { id, schema: content });
    }
    Ok(roots)
}

/// Root IDs for every compiled project, keyed by qualified declaration.
pub(crate) fn roots_in(vfs: &Sources<'_>, modules: &crate::index::Modules) -> Result<Map<String, Hash>> {
    let mut prefixes = crate::Set::new();
    for file in modules.keys() {
        // A mounted project's files live under `@alias/`, possibly nested.
        let physical = crate::physical(file);
        let mut end = 0;
        while let Some(slash) = physical[end..].strip_prefix('@').and_then(|rest| rest.find('/')) {
            end += slash + 2;
        }
        prefixes.insert(physical[..end].to_owned());
    }
    let mut roots = Map::new();
    for prefix in prefixes {
        for (name, root) in project_at(vfs, &prefix)?.1.roots {
            if root.id.len() != 64 {
                return Err(invalid(format!("tl.lock: invalid root ID for {name}")));
            }
            roots.insert(format!("{prefix}{name}"), root.id);
        }
    }
    Ok(roots)
}
