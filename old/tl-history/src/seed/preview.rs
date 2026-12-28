//! A clean fetch projects dependency roots without reading payloads.
//! These facts cannot create a read grant or an execution receipt.
use crate::{
    commits::Commit,
    history::History,
    seed::{Authority, Error, Hash, Map, Origin, ReadSnapshot, Result, SeedInputs, Transaction, encode, key},
};
use serde::{Deserialize, Serialize};
use tl_catalog::ResolvedTable;
use tl_graph::SourceMap;

#[derive(Serialize, Deserialize)]
pub(super) struct Port {
    source: tl_catalog::TableRoot,
    table: ResolvedTable,
    namespace: Option<String>,
}

impl SeedInputs {
    /// A native transfer retains the original table instead of projecting
    /// SQL batches and rebinding the system columns.
    pub fn native(&mut self) {
        for port in self.projections.values_mut() {
            port.table.root = Some(port.source.clone());
        }
    }
}

fn prefix(origin: &Origin) -> Result<String> {
    Ok(format!("projection/ports/{}", key(origin)?))
}

pub(super) fn stage(tx: &dyn Transaction, origin: &Origin, ports: Map<String, Port>) -> Result<()> {
    if ports.len() > 256 || encode(&ports)?.len() > 256 << 10 {
        return Err(Error::PlanStale);
    }
    tx.put(Authority, &prefix(origin)?, &ports)
}

impl<S> History<'_, S> {
    pub fn preview_dependencies(
        self,
        snapshot: &ReadSnapshot,
        names: &SourceMap,
        metadata: &mut SeedInputs,
    ) -> Result<()> {
        if names.tables.len() > 256 {
            return Ok(());
        }
        self.owner.read(|tx, f| {
            snapshot.check(f)?;
            let c = Commit::load(tx, &snapshot.base().manifest.id)?;
            let mut bytes = 0;
            for (path, binding) in &names.tables {
                if binding.ephemeral
                    || names.unresolved.contains(path)
                    || !binding
                        .schema
                        .iter()
                        .enumerate()
                        .all(|(i, field)| binding.columns.get(&field.name) == Some(&binding.row.at(i)))
                {
                    continue;
                }
                let id = &binding.row.node;
                let port = binding.row.port.as_deref().unwrap_or_default();
                let Some(entry) = c.entry(tx, id)? else { continue };
                if entry.imported || entry.node.execution.is_none() {
                    continue;
                }
                let proof = crate::seed::Certificate::load(tx, f, id, &entry.node)?.proof;
                if !proof.available.contains(port) || proof.coverage.ready.is_some() {
                    continue;
                }
                let Some(t) = entry.node.tables.get(port) else { continue };
                if t.schema != binding.schema {
                    continue;
                }
                let data = tl_table::Table::open(tx, &proof.ports[port].content)?;
                let Some((root, namespace)) = data.dependency_root()? else { continue };
                let table = ResolvedTable { root: Some(root), schema: t.schema.clone(), ready: None };
                let value = Port { source: proof.ports[port].clone(), table, namespace };
                bytes += encode(&(path, &value))?.len() + 2;
                if bytes > 256 << 10 {
                    metadata.projections.clear();
                    break;
                }
                metadata.projections.insert(path.clone(), value);
            }
            Ok(())
        })
    }

    pub fn derived_namespace(self, origin: &Origin, path: &str) -> Result<Option<Hash>> {
        self.owner.read(|tx, _| Ok(ports(tx, origin)?.remove(path).and_then(|p| p.namespace)))
    }
}

fn ports(tx: &dyn Transaction, origin: &Origin) -> Result<Map<String, Port>> {
    Ok(tx.get(Authority, &prefix(origin)?)?.unwrap_or_default())
}

pub(crate) fn projected(
    tx: &dyn Transaction,
    origin: &Origin,
    paths: &tl_core::Set<String>,
) -> Result<Map<String, ResolvedTable>> {
    Ok(ports(tx, origin)?.into_iter().filter(|(p, _)| paths.contains(p)).map(|(p, v)| (p, v.table)).collect())
}
