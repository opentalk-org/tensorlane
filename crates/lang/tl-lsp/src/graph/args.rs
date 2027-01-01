//! The constant arguments of a call, by parameter name. Table and column
//! arguments are inputs of the node. A secret only ever shows its name.
use super::node::{Called, Nodes, called};
use crate::{Value, json};
use std::sync::Arc;
use tl_core::Map;
use tl_graph::{
    Arg, CallSpec, Delivery, DesiredGraph, InputSpec, LoopBindings, NodeId, OpKind, OpNode, Projection,
};

/// Characters of one value, without the ellipsis that marks a cut.
const LIMIT: usize = 120;

/// The parameter names of a called function or class, in declaration order.
#[derive(Default)]
pub(super) struct Parameters {
    call: Vec<String>,
    constructor: Vec<String>,
}

pub(super) type Signatures = Called<Arc<Parameters>>;

/// Adds `args` and, for a configured class, `constructor`. Each only when it has a constant.
pub(super) fn render(
    nodes: &Nodes<'_>,
    scopes: &[&DesiredGraph],
    owner: Option<&NodeId>,
    n: &OpNode,
    call: &CallSpec,
    node: &mut Value,
) {
    let owner = owner.and_then(|id| scopes.iter().find_map(|g| g.nodes.get(id)));
    let bindings = owner.and_then(|owner| match &owner.kind {
        OpKind::Loop { bindings, .. } => Some(bindings),
        _ => None,
    });
    let values = Values { nodes, scopes, bindings, n };
    let (args, constructor) = (values.of(&call.args), values.of(&call.constructor));
    // Only a call that has something to name needs its signature.
    if args.is_empty() && constructor.is_empty() {
        return;
    }
    let parameters = called(&nodes.project.signatures, nodes.sources, &call.file, &call.symbol, || {
        let signature = tl_leaf::inspect_in(nodes.sources, &call.file, &call.symbol).ok()?;
        let names = |params: Vec<tl_leaf::Param>| params.into_iter().map(|p| p.name).collect();
        Some(Arc::new(Parameters {
            call: names(signature.params),
            constructor: signature.constructor.map(names).unwrap_or_default(),
        }))
    })
    .unwrap_or_default();
    for (field, values, names) in
        [("args", args, &parameters.call), ("constructor", constructor, &parameters.constructor)]
    {
        if !values.is_empty() {
            node[field] = named(values, names);
        }
    }
}

/// Positional arguments in order, then keywords in the order of the signature.
/// Names that it does not have come last, alphabetically.
fn named(values: Vec<(&str, String)>, names: &[String]) -> Value {
    let mut named = values
        .into_iter()
        .map(|(slot, value)| {
            if let Some(i) = slot.strip_prefix("pos:").and_then(|i| i.parse::<usize>().ok()) {
                let name = names.get(i).cloned().unwrap_or_else(|| format!("arg{i}"));
                return ((false, i), name, value);
            }
            let name = slot.strip_prefix("kw:").unwrap_or(slot);
            let at = names.iter().position(|known| known == name).unwrap_or(usize::MAX);
            ((true, at), name.to_owned(), value)
        })
        .collect::<Vec<_>>();
    named.sort();
    named.into_iter().map(|(_, name, value)| json!({"name":name,"value":value})).collect()
}

struct Values<'a, 'n> {
    nodes: &'a Nodes<'n>,
    scopes: &'a [&'a DesiredGraph],
    /// Of the loop around the call. Equal literals of two loops are one
    /// operation, which only one of them may name.
    bindings: Option<&'a LoopBindings>,
    n: &'a OpNode,
}

impl<'a> Values<'a, '_> {
    /// The constants among the arguments, by slot.
    fn of<'s>(&self, args: &'s Map<String, Arg>) -> Vec<(&'s str, String)> {
        let constants = args.iter().filter(|(_, arg)| self.constant(arg));
        constants.map(|(slot, arg)| (slot.as_str(), self.preview(arg))).collect()
    }

    fn constant(&self, arg: &Arg) -> bool {
        match arg {
            Arg::Literal(_) | Arg::Tensor(..) | Arg::Secret(_) => true,
            Arg::List(items) | Arg::Tuple(items) => items.iter().all(|item| self.constant(item)),
            Arg::Record(_, fields) => fields.values().all(|field| self.constant(field)),
            Arg::Input { .. } => self.scalar(arg).is_some(),
        }
    }

    fn named(&self, id: &NodeId) -> bool {
        let mut exports = self.bindings.into_iter().flat_map(|b| b.exports.values());
        self.nodes.named.contains(id) || exports.any(|export| export.row.node == *id)
    }

    /// The one cell of a literal that no table names, such as an argument of a
    /// fn that its body passes on. A collection parameter reads it as a table.
    fn scalar(&self, arg: &Arg) -> Option<&'a str> {
        let Arg::Input {
            value: Projection::Slot(slot), delivery: Delivery::Value | Delivery::Latest, ..
        } = arg
        else {
            return None;
        };
        let id = &self.n.inputs.get(slot)?.node;
        let source = self.scopes.iter().find_map(|g| g.nodes.get(id))?;
        let OpKind::Input(InputSpec::Inline(rows)) = &source.kind else { return None };
        match rows.as_slice() {
            [row] if !self.named(id) => match row.as_slice() {
                [cell] => Some(cell),
                _ => None,
            },
            _ => None,
        }
    }

    fn preview(&self, arg: &Arg) -> String {
        let mut out = String::new();
        self.write(arg, &mut out);
        if let Some((end, _)) = out.char_indices().nth(LIMIT) {
            out.truncate(end);
            out.push('…');
        }
        out
    }

    /// Stops soon after the limit: a constant can be far larger than its preview.
    fn write(&self, arg: &Arg, out: &mut String) {
        match arg {
            Arg::Literal(text) => push(out, text),
            Arg::Secret(name) => push(out, &format!("secret({name:?})")),
            Arg::Tensor(shape, values) => {
                push(out, &format!("tensor[{}] ", shape.join(", ")));
                push(out, values);
            }
            Arg::List(items) => self.write_all(("[", "]"), items.iter().map(|item| (None, item)), out),
            Arg::Tuple(items) => self.write_all(("(", ")"), items.iter().map(|item| (None, item)), out),
            Arg::Record(_, fields) => {
                self.write_all(("{ ", " }"), fields.iter().map(|(name, field)| (Some(name), field)), out);
            }
            Arg::Input { .. } => push(out, self.scalar(arg).unwrap_or_default()),
        }
    }

    fn write_all<'s>(
        &self,
        (open, close): (&str, &str),
        items: impl Iterator<Item = (Option<&'s String>, &'s Arg)>,
        out: &mut String,
    ) {
        out.push_str(open);
        for (i, (name, item)) in items.enumerate() {
            if out.chars().nth(LIMIT).is_some() {
                return;
            }
            if i > 0 {
                out.push_str(", ");
            }
            if let Some(name) = name {
                out.push_str(name);
                out.push_str(": ");
            }
            self.write(item, out);
        }
        out.push_str(close);
    }
}

/// One character over the limit is enough to see that a value is cut.
fn push(out: &mut String, text: &str) {
    out.extend(text.chars().take(LIMIT + 1));
}
