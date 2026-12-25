//! Combine only persisted nodes with display details from the authorized
//! revision. Parameter names are public, their bound values stay private.
use crate::{commits::Entry, system::*};
use tl_graph::{DesiredGraph, OpKind, SourceMap};

#[derive(Default)]
pub(crate) struct Details {
    executable: String,
    name: Option<String>,
    code_hash: Option<String>,
    packages: Option<String>,
    reaches: Option<String>,
    init: Option<String>,
    args: Option<String>,
    doc: Option<String>,
}

impl<S> QueryAccess<S> {
    pub fn describe_operations(&mut self, graph: &DesiredGraph, names: &SourceMap) -> Result<()> {
        let mut operations = Operations::new();
        for (id, node) in &graph.nodes {
            let hash = &node.op_hash;
            let mut info = Details { executable: hash.clone(), ..Default::default() };
            if let OpKind::Compute { call, .. } = &node.kind {
                info.name = Some(format!("{}:{}", call.file, call.symbol));
                let params = |args: &Map<_, _>| {
                    serde_json::to_string(&args.keys().collect::<Vec<&String>>()).map_err(runtime)
                };
                info.init = Some(params(&call.constructor)?);
                info.args = Some(params(&call.args)?);
                if let Some(source) = names.implementations.get(hash) {
                    info.code_hash = Some(source.code_hash.clone());
                    info.doc.clone_from(&source.doc);
                    info.packages = Some(serde_json::to_string(&source.packages).map_err(runtime)?);
                    info.reaches = Some(serde_json::to_string(&source.reaches).map_err(runtime)?);
                }
            }
            operations.insert(id.0.clone(), info);
        }
        for (label, table) in &names.tables {
            if !table.ephemeral
                && table.temp.is_empty()
                && !names.unresolved.contains(label)
                && let Some(info) = operations.get_mut(&table.row.node.0)
                && info.name.is_none()
            {
                info.name = Some(label.clone());
            }
        }
        self.operations = Arc::new(operations);
        Ok(())
    }
}

pub(super) fn rows(nodes: &[Entry], operations: &Operations) -> Vec<(&'static str, ArrayRef)> {
    let ops = nodes
        .iter()
        .filter_map(|n| {
            let h = n.op.as_ref()?;
            let info = operations.get(&n.node.lineage_hash).filter(|i| &i.executable == h);
            Some((&n.node, h, info))
        })
        .collect::<Vec<_>>();
    vec![
        ("node", strings(ops.iter().map(|(n, ..)| Some(&n.lineage_hash)))),
        ("hash", strings(ops.iter().map(|(n, ..)| Some(&n.canonical_op_hash)))),
        ("executable", strings(ops.iter().map(|(_, h, _)| Some(*h)))),
        ("name", strings(ops.iter().map(|(.., i)| i.as_ref()?.name.as_ref()))),
        ("code_hash", strings(ops.iter().map(|(.., i)| i.as_ref()?.code_hash.as_ref()))),
        ("packages", strings(ops.iter().map(|(.., i)| i.as_ref()?.packages.as_ref()))),
        ("reaches", strings(ops.iter().map(|(.., i)| i.as_ref()?.reaches.as_ref()))),
        ("init", strings(ops.iter().map(|(.., i)| i.as_ref()?.init.as_ref()))),
        ("args", strings(ops.iter().map(|(.., i)| i.as_ref()?.args.as_ref()))),
        ("doc", strings(ops.iter().map(|(.., i)| i.as_ref()?.doc.as_ref()))),
        ("current", Arc::new(BooleanArray::from_iter(ops.iter().map(|(.., i)| Some(i.is_some()))))),
        (
            "keeps",
            strings(ops.iter().map(|(n, h, _)| (*h != &n.canonical_op_hash).then_some(&n.canonical_op_hash))),
        ),
    ]
}
