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
mod canonical;
mod constants;
mod grouping;
mod output;
mod spread;

pub struct Operation {
    call: CallSpec,
    sig: Signature,
    actor: Option<ActorId>,
    origins: crate::Set<String>,
}

/// A declaration shares its state through every imported alias. Distinguish
/// equal constructors, and calls on the same actor, by anonymous occurrence.
/// Only the lookup table uses source names, never the serialized identities.
#[derive(Default)]
pub(crate) struct Actors {
    declarations: Map<String, ActorId>,
    instances: Map<String, usize>,
    calls: Map<ActorId, (usize, InputRef)>,
}

impl Actors {
    fn instance(&mut self, symbol: &str, constructor: String) -> ActorId {
        self.declarations
            .entry(symbol.into())
            .or_insert_with(|| {
                let ordinal = self.instances.entry(constructor.clone()).or_default();
                let id = digest("actor-instance", [constructor, ordinal.to_string()]);
                *ordinal += 1;
                id
            })
            .clone()
    }

    fn transition(
        &mut self,
        actor: &ActorId,
        hash: String,
        inputs: &mut Map<String, InputRef>,
    ) -> (String, tl_graph::NodeId) {
        // A state dependency makes selection and scheduling follow the same
        // source-stable transition order as anonymous call identity.
        let mut ordinal = 0;
        if let Some((count, last)) = self.calls.get(actor) {
            inputs.insert(tl_graph::ACTOR_STATE.into(), last.clone());
            ordinal = *count;
        }
        let hash = digest("actor-call", [hash, ordinal.to_string()]);
        let id = lineage(&hash, inputs);
        self.calls.insert(actor.clone(), (ordinal + 1, InputRef { node: id.clone(), ..Default::default() }));
        (hash, id)
    }

    pub(super) fn exit_loop(&mut self, root: &OpNode) {
        let OpKind::Loop { body, .. } = &root.kind else { return };
        for id in body.actors.keys() {
            if let Some((_, last)) = self.calls.get_mut(id)
                && body.nodes.contains_key(&last.node)
            {
                last.node.clone_from(&root.id);
            }
        }
    }
}

impl Compiler<'_> {
    pub fn operation(&mut self, file: &str, n: &str) -> Result<Operation> {
        let full = self.idx.resolve(file, n);
        let (f, _) = split(&full);
        let (leaf, ctor, actor) = match self.idx.defs.get(&full) {
            Some(Item::Op(_, Expr::Call(name, args), actor, span)) => {
                (self.idx.resolve(f, name), Some((args.clone(), *span)), *actor)
            }
            _ => (full.clone(), None, None),
        };
        let (src, symbol, sig) =
            self.idx.leaves.get(&leaf).cloned().ok_or_else(|| invalid(format!("undefined operation {n}")))?;
        if actor.is_none() && sig.output == crate::leaf::Annotation::Service {
            return Err(invalid(format!("{n} has no __call__, declare an actor")));
        }
        let mut call = CallSpec { file: src, symbol, ..Default::default() };
        let mut ctx = Bindings::default();
        match (&sig.constructor, ctor) {
            // Constructor arguments belong to the op declaration, not its caller.
            (Some(params), Some((args, span))) => {
                let args = args.plain()?;
                call.constructor = self.within(span, |c| c.arguments(f, params, args, None, &mut ctx))?;
            }
            (None, None) => (),
            _ => return Err(invalid(format!("invalid constructor for {n}"))),
        }
        let id = if let Some(deterministic) = actor {
            let ctor_hash = sig
                .constructor
                .as_deref()
                .map(|params| canonical::canonical_args(params, &call.constructor))
                .unwrap_or_else(|| call.constructor.clone());
            let args = serde_json::to_string(&ctor_hash).map_err(runtime)?;
            let constructor = digest("actor", [sig.hash.clone(), args, deterministic.to_string()]);
            let h = self.actors.instance(&full, constructor);
            self.graph.actors.entry(h.clone()).or_insert_with(|| ActorSpec {
                call: call.clone(),
                deterministic,
                hints: Map::new(),
            });
            self.map.actors.insert(full.clone(), h.clone());
            Some(h)
        } else {
            None
        };
        Ok(Operation { call, sig, actor: id, origins: ctx.origins })
    }

    pub fn call(
        &mut self,
        k: &str,
        n: &str,
        args: &Arguments,
        domain: Option<(String, InputRef)>,
    ) -> Result<(OpNode, crate::Set<String>, usize)> {
        let (file, name) = split(k);
        let Operation { mut call, sig, actor, origins } = self.operation(file, n)?;
        if sig.output == crate::leaf::Annotation::Service {
            return Err(invalid(format!("actor {n} has no __call__")));
        }
        let attached = domain.is_some();
        let mut ctx = Bindings {
            site: index::key(physical(file), name),
            row: domain,
            attached,
            origins,
            ..Default::default()
        };
        call.args = self
            .arguments(file, &sig.params, &args.args, Some(&args.scope), &mut ctx)
            .map_err(|e| e.context(n))?;
        call.scope = self.invocation_scope(file, &args.scope, &mut ctx)?;
        if let InvocationScope::Window { count, .. } = &mut call.scope {
            *count = self.window_size(k, n, *count)?;
        }
        call.order = args.order.unwrap_or_default();
        call.key = args.key.clone();
        let output::Outputs { delivery, fields: outputs, records, contracts } =
            self.outputs(file, sig.output, call.vectorized(), &ctx.keys)?;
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
        let ctor_hash = sig
            .constructor
            .as_deref()
            .map(|params| canonical::canonical_args(params, &call.constructor))
            .unwrap_or_else(|| call.constructor.clone());
        let args_hash = canonical::canonical_args(&sig.params, &call.args);
        let logical = (&ctor_hash, &args_hash, call.scope, call.order, call.output, key, &actor);
        let version = if ctx.keys.is_empty() { "compute" } else { "compute-group-columns" };
        let identity = [sig.hash, serde_json::to_string(&logical).map_err(runtime)?];
        let h = digest(version, identity.into_iter().chain(contracts));
        let (h, id) = match &actor {
            Some(actor) => self.actors.transition(actor, h, &mut ctx.inputs),
            None => {
                let id = lineage(&h, &ctx.inputs);
                (h, id)
            }
        };
        for (port, record) in records {
            if port.is_empty() {
                self.records.insert(k.into(), record);
            } else if let Ok(index) = port.parse::<usize>()
                && let Some(Item::Let(binding)) = self.idx.defs.get(k)
                && let Some(name) = binding.names.get(index)
            {
                self.records.insert(index::key(file, name), record);
            }
        }
        if args.batch_limit.is_some() && !call.vectorized() {
            return Err(invalid("@batch<=N requires a vectorized row signature"));
        }
        self.map.implementations.insert(h.clone(), sig.source);
        let sig_path = (call.file.clone(), call.symbol.clone());
        let mut node = OpNode {
            id,
            kind: OpKind::Compute { shape, runtime: sig.runtime, call: Box::new(call) },
            actors: actor.iter().cloned().collect(),
            inputs: ctx.inputs,
            outputs,
            op_hash: h,
            persist: PersistMode::Auto,
            hints: Map::new(),
        };
        let site = |node: &OpNode, op: &str, spread| Site {
            file: physical(file).into(),
            op: op.into(),
            edge: name.into(),
            node: node.id.clone(),
            actor: actor.clone(),
            persist: PersistMode::Auto,
            parent: None,
            spread,
        };
        let site_idx = self.sites.len();
        let (writers, views) = match self.per_writer(&node) {
            Some(split) => (Some(split.calls), split.views),
            None => (None, Vec::new()),
        };
        if let Some(writers) = &writers {
            // The binding names the spread of the results. Each writer's
            // call is a site of the op that follows the binding's tier.
            let result = spread::results(&node, writers);
            self.record_spread(k, &result.id, node.inputs, &views);
            node = result;
            self.map.spreads.insert(node.id.clone(), writers.iter().map(|call| call.id.clone()).collect());
            self.sites.push(site(&node, "", Some(site_idx)));
        }
        for call in writers.as_deref().unwrap_or(std::slice::from_ref(&node)) {
            if let Some(limit) = args.batch_limit {
                // Equivalent calls share a worker. Respect both defaults until explicitly tuned.
                let width = self.batch_limits.entry(call.id.clone()).or_insert(limit);
                *width = (*width).min(limit);
            }
            for path in [format!("{}:{}", sig_path.0, sig_path.1), index::key(physical(file), n)] {
                self.map.ops.entry(path).or_default().insert(call.id.clone());
            }
            let spread = writers.is_some().then_some(site_idx);
            self.sites.push(Site { parent: spread, ..site(call, n, spread) });
        }
        for (view, spread) in views {
            self.views.entry(view.id.clone()).or_default().insert(spread);
            self.emit(k, view, PersistMode::Auto)?;
        }
        for call in writers.into_iter().flatten() {
            self.emit(k, call, PersistMode::Auto)?;
        }
        Ok((node, ctx.origins, site_idx))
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
