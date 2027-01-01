//! One operation of `tensorlane/graph`, in the same shape at module level and
//! inside a loop body.
use super::{
    Labels, Project, args, definition, invocation, kind, loops, render_schema, statements::Statements,
};
use crate::{Value, expansion::Documents, json};
use std::sync::{Mutex, PoisonError};
use tl_core::{Map, Result, Set};
use tl_graph::{
    Compilation, ComputeShape, DesiredGraph, InputRef, NodeId, OpKind, OpNode, SpreadSource, SqlScalar,
};
use tl_leaf::Sources;

/// What a snapshot knows of its called functions, by file and name.
/// None is a function that its source does not have.
pub(super) type Called<T> = Mutex<Map<(String, String), Option<T>>>;

/// Nobody waits while a file is parsed. Requests share what is known, so one
/// whose snapshot was withdrawn midway leaves no miss to the others.
pub(super) fn called<T: Clone>(
    known: &Called<T>,
    sources: &Sources<'_>,
    file: &str,
    symbol: &str,
    find: impl FnOnce() -> Option<T>,
) -> Option<T> {
    let called = (file.to_owned(), symbol.to_owned());
    let known = || known.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(found) = known().get(&called) {
        return found.clone();
    }
    let found = find();
    if found.is_some() || sources.ensure_current().is_ok() {
        known().insert(called, found.clone());
    }
    found
}

pub(crate) struct Nodes<'a> {
    pub c: &'a Compilation,
    pub sources: &'a Sources<'a>,
    pub labels: &'a Labels,
    /// A Keep selector names an operation by its one unambiguous binding.
    pub selectors: Map<&'a NodeId, &'a String>,
    pub chains: Documents<'a>,
    pub statements: Statements<'a>,
    pub(super) project: &'a Project,
    /// The operations that make the rows of a module-level table.
    pub(super) named: Set<&'a NodeId>,
    /// The open files and the module-level operations that the graph shows.
    shown: (&'a Set<&'a str>, &'a Set<&'a NodeId>),
}

impl<'a> Nodes<'a> {
    pub fn new(
        sources: &'a Sources<'a>,
        c: &'a Compilation,
        labels: &'a Labels,
        chains: Documents<'a>,
        project: &'a Project,
        shown: (&'a Set<&'a str>, &'a Set<&'a NodeId>),
    ) -> Self {
        let selectors = c
            .names
            .ops
            .iter()
            .filter(|(_, ids)| ids.len() == 1)
            .map(|(name, ids)| (ids.first().unwrap(), name))
            .collect();
        let statements = Statements::new(sources, &c.names.spans);
        let named = c.names.tables.values().map(|t| &t.row.node).collect();
        Self { c, sources, labels, selectors, chains, statements, project, named, shown }
    }

    /// `scopes` resolve input columns: the loop body, if any, then the module
    /// graph. `owner` is the loop of that body. `location` is the declaring
    /// file and range.
    pub fn render(
        &self,
        scopes: &[&DesiredGraph],
        owner: Option<&NodeId>,
        n: &OpNode,
        location: Option<(&str, Value)>,
        tables: &[&String],
    ) -> Result<Value> {
        let id = &n.id;
        let (kind, name) = kind(n);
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
        let (path, range) = location.unzip();
        let mut read = inputs(scopes, &n.inputs);
        // A folded scalar is no input of the query, but it was written as one:
        // in an open file or where the query is located.
        let (open, active) = self.shown;
        let bodies = &scopes[..scopes.len() - 1];
        let folded = scalars(self.c, owner, id)
            .filter(|s| open.contains(s.file.as_str()) || path == Some(s.file.as_str()))
            .map(|s| &s.input)
            .filter(|r| active.contains(&r.node) || bodies.iter().any(|g| g.nodes.contains_key(&r.node)));
        read.extend(folded.enumerate().map(|(i, r)| input(scopes, &format!("scalar:{i}"), r)));
        let mut node = json!({"id":id,"kind":kind,"name":name,"op_hash":n.op_hash,"inputs":read,
            "outputs":outputs,"ports":ports,"persist":n.persist,"range":range,
            "path":path,"actor":!n.actors.is_empty(),"tables":tables});
        // A `let` or `extend` column in a fn is no table of the graph.
        if tables.is_empty()
            && let Some(name) = self.c.names.bindings.get(id)
        {
            node["binding"] = json!(name);
        }
        // The chain of a node in a loop body starts with the fn calls around the loop.
        if let Some(frames) = self.c.names.expansions.get(id) {
            node["expansion"] = self.chains.render(frames);
        }
        // The results of a call over a spread: its calls per writer and their
        // views fold back into the one call written, over its own inputs.
        if let (Some(calls), Some(source)) = (self.c.names.spreads.get(id), written(self.c, owner, id)) {
            node["spread"] =
                json!({"calls":calls,"views":source.views,"inputs":inputs(scopes, &source.inputs)});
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
            let find = || definition(self.sources, n);
            node["source"] =
                json!(called(&self.project.definitions, self.sources, &call.file, &call.symbol, find));
            node["keys"] = json!(call.key);
            args::render(self, scopes, owner, n, call, &mut node);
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

/// The call over a spread that a node was written as in the body of the loop
/// `owner`, or at module level. Loops with equal calls share the node, but
/// each can read a spread of its own.
pub(super) fn written<'a>(
    c: &'a Compilation,
    owner: Option<&NodeId>,
    id: &NodeId,
) -> Option<&'a SpreadSource> {
    c.names.spread_sources.get(id)?.iter().find(|source| source.owner.as_ref() == owner)
}

/// The scalars that a query was written over in the body of the loop `owner`,
/// or at module level, in any file.
pub(super) fn scalars<'a>(
    c: &'a Compilation,
    owner: Option<&NodeId>,
    id: &NodeId,
) -> impl Iterator<Item = &'a SqlScalar> {
    c.names.sql_scalars.get(id).into_iter().flatten().filter(move |s| s.owner.as_ref() == owner)
}

/// The inputs of a call in slot order, each with the name of its column.
fn inputs(scopes: &[&DesiredGraph], inputs: &Map<String, InputRef>) -> Vec<Value> {
    inputs.iter().map(|(slot, r)| input(scopes, slot, r)).collect()
}

fn input(scopes: &[&DesiredGraph], slot: &str, r: &InputRef) -> Value {
    let port = r.port.as_deref().unwrap_or_default();
    let col =
        r.column.and_then(|i| scopes.iter().find_map(|g| g.nodes.get(&r.node))?.outputs.get(port)?.get(i));
    json!({"id":r.node,"port":port,"column":col.map(|f|&f.name),"ordinal":r.column,"slot":slot})
}
