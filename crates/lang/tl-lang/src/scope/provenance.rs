//! What the source says about operations beyond the graph: the scalars folded
//! into queries and the names in fn bodies. Written only to the source map.
use crate::{Compiler, InputRef, Map, NodeId, Set, split};
use tl_graph::SqlScalar;

impl Compiler<'_> {
    /// Record the scalars folded into the query `result`, written in `scope`.
    /// The identity of a loop is known only after its body.
    pub(crate) fn record_scalars(&mut self, scope: &str, result: &NodeId, inputs: Vec<InputRef>) {
        let file = self.expansions.module(scope).to_owned();
        let looped = self.expansions.enclosing_loop(scope).is_some();
        let body = looped.then(|| self.expansions.owner(scope).to_owned());
        for input in inputs {
            let scalar = SqlScalar { owner: None, file: file.clone(), input };
            match &body {
                Some(body) => {
                    self.loop_scalars.entry(body.clone()).or_default().push((result.clone(), scalar));
                }
                None => self.add_scalar(result.clone(), scalar),
            }
        }
    }

    /// Give the scalars recorded in the body `scope` their loop.
    pub(super) fn own_scalars(&mut self, scope: &str, root: &NodeId) {
        for (result, scalar) in self.loop_scalars.remove(scope).unwrap_or_default() {
            self.add_scalar(result, SqlScalar { owner: Some(root.clone()), ..scalar });
        }
    }

    fn add_scalar(&mut self, result: NodeId, scalar: SqlScalar) {
        let known = self.map.sql_scalars.entry(result).or_default();
        if !known.contains(&scalar) {
            known.push(scalar);
        }
    }

    /// The names that fn bodies give to operations: of the `let` that has all
    /// columns of one, or of the `extend` column that it computes. Equal
    /// operations are one node, so one that has several names gets none.
    pub(crate) fn fn_bindings(&self) -> Map<NodeId, String> {
        let mut names = Map::<&NodeId, Set<&str>>::new();
        for (key, table) in &self.map.tables {
            let (scope, local) = split(key);
            if !self.expansions.function(scope) || local.contains(['$', '.']) {
                continue;
            }
            let row = &table.row;
            if row.port.is_none() && table.columns.values().all(|source| source.node == row.node) {
                names.entry(&row.node).or_default().insert(local);
            }
            // An operation in `extend` with one output has exactly one column.
            for (field, source) in &table.columns {
                if source.node != row.node && source.port.is_none() && source.column == Some(0) {
                    names.entry(&source.node).or_default().insert(field);
                }
            }
        }
        let only = |(id, names): (&NodeId, Set<&str>)| {
            (names.len() == 1).then(|| (id.clone(), names.into_iter().collect()))
        };
        names.into_iter().filter_map(only).collect()
    }
}
