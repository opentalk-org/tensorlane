//! Resolve the logical invocation before hashing. Vector widths stay outside the hash.
use crate::syntax::{Arguments, Clause};
use crate::{
    ActorId, ActorSpec, CallSpec, Compiler, ComputeShape, Expr, Field, InputRef, Item, Map, OpKind, OpNode,
    PersistMode, Result, Schema, Site, TypeSpec, digest, index, invalid, leaf::Signature, lineage, physical,
    runtime, split,
};
use bind::Bindings;
use tl_graph::{InvocationScope, OutputDelivery};

mod bind;
mod constants;
mod grouping;
mod output;

pub struct Operation {
    call: CallSpec,
    sig: Signature,
    actor: Option<ActorId>,
}

impl Compiler<'_> {
    pub fn operation(&mut self, file: &str, n: &str) -> Result<Operation> {
        let full = self.idx.resolve(file, n);
        let (f, _) = split(&full);
        let (leaf, ctor, actor) = match self.idx.defs.get(&full) {
            Some(Item::Op(_, Expr::Call(name, args), actor)) => {
                (self.idx.resolve(f, name), Some(args.clone()), *actor)
            }
            _ => (full.clone(), None, None),
        };
        let (src, symbol, sig) =
            self.idx.leaves.get(&leaf).cloned().ok_or_else(|| invalid(format!("undefined operation {n}")))?;
        let mut call = CallSpec { file: src, symbol, ..Default::default() };
        match (&sig.constructor, ctor) {
            (Some(params), Some(args)) => {
                let mut ctx = Bindings::default();
                call.constructor = self.arguments(f, params, args.plain()?, None, &mut ctx)?;
            }
            (None, None) => (),
            _ => return Err(invalid(format!("invalid constructor for {n}"))),
        }
        let id = actor.map(|deterministic| {
            let h = digest(
                "actor",
                [sig.hash.clone(), format!("{:?}", call.constructor), deterministic.to_string()],
            );
            self.graph
                .actors
                .insert(h.clone(), ActorSpec { call: call.clone(), deterministic, hints: Map::new() });
            h
        });
        Ok(Operation { call, sig, actor: id })
    }

    pub fn call(
        &mut self,
        k: &str,
        n: &str,
        args: &Arguments,
        domain: Option<(String, InputRef)>,
    ) -> Result<OpNode> {
        let (file, name) = split(k);
        let Operation { mut call, sig, actor } = self.operation(file, n)?;
        let attached = domain.is_some();
        let mut ctx = Bindings { row: domain, ..Default::default() };
        call.args = self
            .arguments(file, &sig.params, &args.args, Some(&args.scope), &mut ctx)
            .map_err(|e| e.context(n))?;
        call.scope = self.invocation_scope(file, &args.scope, &mut ctx)?;
        if let InvocationScope::Window { count, .. } = &mut call.scope {
            *count = self.window_size(k, n, *count)?;
        }
        call.order = args.order.unwrap_or_default();
        call.key = args.key.clone();
        let (delivery, outputs) = self.outputs(file, sig.output, call.vectorized(), &ctx.keys)?;
        call.output = delivery;
        let alternatives = outputs.len() > 1 && !outputs.contains_key("0");
        let many = call.output != OutputDelivery::Single;
        let shape = compute_shape(call.scope, many);
        if let Some((origin, row)) = ctx.row {
            ctx.inputs.insert("row".into(), row);
            if shape == ComputeShape::Map1To1 && !attached && !alternatives {
                self.origins.insert(k.into(), origin);
            }
        }
        if attached && (args.scope != Clause::Rows || many || alternatives) {
            return Err(invalid(format!("{k} requires a 1:1 op")));
        }
        let key = output_key(&outputs, &call.key, many)?;
        let logical = (&call.constructor, &call.args, call.scope, call.order, call.output, key, &actor);
        let version = if ctx.keys.is_empty() { "compute" } else { "compute-group-columns" };
        let h = digest(version, [sig.hash, serde_json::to_string(&logical).map_err(runtime)?]);
        let id = lineage(&h, &ctx.inputs);
        if let Some(limit) = args.batch_limit {
            if !call.vectorized() {
                return Err(invalid("@batch<=N requires a vectorized row signature"));
            }
            // Equivalent calls share a worker. Respect both defaults until explicitly tuned.
            let width = self.batch_limits.entry(id.clone()).or_insert(limit);
            *width = (*width).min(limit);
        }
        for path in [format!("{}:{}", call.file, call.symbol), index::key(physical(file), n)] {
            self.map.ops.entry(path).or_default().insert(id.clone());
        }
        self.sites.push(Site {
            file: physical(file).into(),
            op: n.into(),
            edge: name.into(),
            node: id.clone(),
            actor: actor.clone(),
        });
        Ok(OpNode {
            id,
            kind: OpKind::Compute { shape, runtime: sig.runtime, call: Box::new(call) },
            actors: actor.into_iter().collect(),
            inputs: ctx.inputs,
            outputs,
            op_hash: h,
            persist: PersistMode::Stored,
            hints: Map::new(),
        })
    }
}

fn compute_shape(scope: InvocationScope, many: bool) -> ComputeShape {
    use ComputeShape::*;
    match (scope, many) {
        (InvocationScope::Once, false) => Once,
        (InvocationScope::Once, true) => Source,
        (InvocationScope::Row, false) => Map1To1,
        (InvocationScope::Row, true) => Expand1ToN,
        (_, false) => Reduce,
        (_, true) => ManyToMany,
    }
}

fn key_type(ty: &TypeSpec) -> bool {
    matches!(ty, TypeSpec::Int | TypeSpec::Str | TypeSpec::Bool | TypeSpec::Timestamp | TypeSpec::Float)
}

fn output_key(outputs: &Map<String, Schema>, fields: &[String], many: bool) -> Result<Vec<usize>> {
    if !many && !fields.is_empty() {
        return Err(invalid("key requires a list or iterator output"));
    }
    let mut ordinals = vec![];
    for schema in outputs.values() {
        for name in fields {
            let index = schema
                .iter()
                .position(|f| f.name == *name && key_type(&f.ty))
                .ok_or_else(|| invalid(format!("missing or invalid emitted key {name}")))?;
            ordinals.push(index);
        }
    }
    Ok(ordinals)
}
