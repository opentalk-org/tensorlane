//! What this project runs itself although an upstream project has it as well.
use super::{Required, stored};
use tl_core::{Map, Result, Set};
use tl_graph::{NodeId, SourceMap};
use tl_store::Store;

/// Nodes of this project that equal a table which the upstream commit does not
/// have, for example of a file that never ran there. They run here.
pub(super) fn nodes<S>(
    store: &Store<S>,
    required: &Required,
    (names, mounts): (&SourceMap, &[&String]),
    mounted: &Set<NodeId>,
    copies: &Map<String, String>,
) -> Result<Set<NodeId>> {
    let local = |path: &String| !mounts.iter().any(|m| path.starts_with(m.as_str()));
    let created = names.sources.iter().filter(|(file, _)| local(file)).flat_map(|(_, ids)| ids);
    let mut own: Set<_> = created.filter(|id| mounted.contains(*id)).cloned().collect();
    for mount in mounts {
        if own.is_empty() {
            break;
        }
        let columns = |t| stored(t).map(|(_, r)| &r.node);
        let paths = names.tables.iter().filter_map(|(name, t)| {
            let path = name.strip_prefix(mount.as_str())?;
            let found = columns(t).chain([&t.row.node]).any(|id| own.contains(id));
            (found && !path.starts_with('@') && !t.ephemeral).then(|| path.to_owned())
        });
        let paths = paths.collect::<Set<_>>();
        let (sha, remote) = &required[*mount];
        if paths.is_empty() || sha.is_empty() {
            continue;
        }
        let saved = copies.get(*mount);
        let known = store.history().dependency(sha, remote.as_deref(), saved, &paths, &mut Map::new())?;
        for path in &paths {
            // Without a copy a table can also be one that is not predictable.
            if known.as_ref().is_none_or(|(copy, _, tables)| copy.is_none() || tables.contains_key(path)) {
                let table = &names.tables[&format!("{mount}{path}")];
                own.remove(&table.row.node);
                own.retain(|id| !columns(table).any(|kept| kept == id));
            }
        }
    }
    Ok(own)
}
