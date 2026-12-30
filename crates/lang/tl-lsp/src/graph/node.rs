//! One operation of `tensorlane/graph`, in the same shape at module level and
//! inside a loop body.
use super::{Labels, definition, invocation, kind, loops, render_schema};
use crate::{Value, expansion::Documents, json};
use std::sync::{Mutex, PoisonError};
use tl_core::{Map, Result};
use tl_graph::{Compilation, ComputeShape, DesiredGraph, NodeId, OpKind, OpNode};
use tl_leaf::Sources;

/// Where the called functions of a snapshot are defined, by file and name.
pub(super) type Definitions = Mutex<Map<(String, String), Value>>;

pub(crate) struct Nodes<'a> {
    pub c: &'a Compilation,
    pub sources: &'a Sources<'a>,
    pub labels: &'a Labels,
    /// A Keep selector names an operation by its one unambiguous binding.
    pub selectors: Map<&'a NodeId, &'a String>,
    pub chains: Documents<'a>,
    definitions: &'a Definitions,
}

impl<'a> Nodes<'a> {
    pub fn new(
        sources: &'a Sources<'a>,
        c: &'a Compilation,
        labels: &'a Labels,
        chains: Documents<'a>,
        definitions: &'a Definitions,
    ) -> Self {
        let selectors = c
            .names
            .ops
            .iter()
            .filter(|(_, ids)| ids.len() == 1)
            .map(|(name, ids)| (ids.first().unwrap(), name))
            .collect();
        Self { c, sources, labels, selectors, chains, definitions }
    }

    /// Where a called function is defined. Nobody waits while a file is parsed, and only what was found is kept.
    fn definition(&self, n: &OpNode, file: &str, symbol: &str) -> Option<Value> {
        let called = (file.to_owned(), symbol.to_owned());
        let known = || self.definitions.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(found) = known().get(&called) {
            return Some(found.clone());
        }
        let found = definition(self.sources, n)?;
        known().insert(called, found.clone());
        Some(found)
    }

    /// `scopes` resolve input columns: the loop body, if any, then the module
    /// graph. `location` is the declaring file and range.
    pub fn render(
        &self,
        scopes: &[&DesiredGraph],
        n: &OpNode,
        location: Option<(&str, &Value)>,
        tables: &[&String],
    ) -> Result<Value> {
        let id = &n.id;
        let (kind, name) = kind(n);
        let inputs = n
            .inputs
            .iter()
            .map(|(slot, r)| {
                let port = r.port.as_deref().unwrap_or_default();
                let col = r.column.and_then(|i| {
                    scopes.iter().find_map(|g| g.nodes.get(&r.node))?.outputs.get(port)?.get(i)
                });
                json!({"id":r.node,"port":port,"column":col.map(|f|&f.name),"ordinal":r.column,"slot":slot})
            })
            .collect::<Vec<_>>();
        let outputs = n.outputs.values().flatten().map(|f| &f.name).collect::<Vec<_>>();
        let ports = n
            .outputs
            .iter()
            .map(|(port, schema)| {
                let mut fields = render_schema(schema);
                if fields.len() == 1
                    && let Some(names) = self.labels.get(id).and_then(|p| p.get(port))
                    && names.len() == 1
                {
                    fields[0]["binding"] = json!(names.first());
                }
                (port, fields)
            })
            .collect::<Map<_, _>>();
        let mut node = json!({"id":id,"kind":kind,"name":name,"op_hash":n.op_hash,"inputs":inputs,
            "outputs":outputs,"ports":ports,"persist":n.persist,"range":location.map(|l|l.1),
            "path":location.map(|l|l.0),"actor":!n.actors.is_empty(),"tables":tables});
        // A loop body inherits its loop's fn chain; only module-level nodes carry one.
        if scopes.len() == 1
            && let Some(frames) = self.c.names.expansions.get(id)
        {
            node["expansion"] = self.chains.render(frames);
        }
        if let OpKind::Compute { shape, runtime, call } = &n.kind {
            node["shape"] = json!(shape);
            node["runtime"] = json!(runtime);
            node["scope"] = json!(call.scope);
            node["invocation"] = json!(invocation(n));
            node["output"] = json!(call.output);
            node["order"] = json!(call.order);
            node["definition"] = json!(call.file);
            // Null when the source has no such declaration.
            node["source"] = json!(self.definition(n, &call.file, &call.symbol));
            node["keys"] = json!(call.key);
            if *shape != ComputeShape::Reduce
                && let Some(selector) = self.selectors.get(id)
            {
                node["keep"] = json!(selector);
            }
        } else if let OpKind::Sql(spec) = &n.kind {
            node["incremental"] = json!(spec.incremental);
            // The query as compiled, inputs as `$in0`, `$in1`… in input order (Workbench hover).
            node["query"] = json!(spec.query);
        } else if let OpKind::Loop { body, max_iters, .. } = &n.kind {
            node["steps"] = json!(body.nodes.len());
            node["max_iters"] = json!(max_iters);
            node["body"] = loops::body(self, scopes, n)?;
        }
        Ok(node)
    }
}
