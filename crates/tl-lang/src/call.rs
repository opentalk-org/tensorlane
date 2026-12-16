use super::{
    ActorId, ActorSpec, Arg, Binding, CallSpec, Compiler, ComputeShape, Expr, Field, InputRef, Item, Map,
    OpKind, OpNode, PersistMode, Result, Set, Site, TypeSpec, digest, index, invalid, leaf, lineage,
    physical, runtime, split, strip, value,
};
use TypeSpec::{List, Named, Str};
use leaf::{Param, Signature};
#[derive(Default)]
pub struct Args {
    pub inputs: Map<String, InputRef>,
    pub domains: Vec<InputRef>,
    pub follow: bool,
    pub grouped: bool,
}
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
                let mut ctx = Args::default();
                call.constructor = self.arguments(f, params, &args, &mut ctx)?;
                if !ctx.inputs.is_empty() {
                    return Err(invalid("constructor requires constants"));
                }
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
    fn arguments(
        &mut self,
        file: &str,
        params: &[Param],
        args: &[(String, Expr)],
        ctx: &mut Args,
    ) -> Result<Map<String, Arg>> {
        let mut seen = Set::new();
        let mut bound = Map::new();
        for (i, (name, e)) in args.iter().enumerate() {
            let (p, slot) = if name.is_empty() {
                (params.get(i), format!("pos:{i}"))
            } else {
                (params.iter().find(|p| &p.name == name), format!("kw:{name}"))
            };
            let p = p.ok_or_else(|| invalid(format!("unexpected argument {slot}")))?;
            if !seen.insert(&p.name) {
                return Err(invalid(format!("duplicate argument {}", p.name)));
            }
            let arg = if p.stream {
                let Expr::Call(n, a) = e else { return Err(invalid(format!("{} expects stream", p.name))) };
                if n != "stream" || a.is_empty() {
                    return Err(invalid("expected stream input"));
                }
                let mut opts = Map::new();
                for (k, v) in &a[1..] {
                    let val = self.literal(file, v)?;
                    match k.as_str() {
                        "by" if val.is_string() => {
                            let Expr::Ref(src) = &a[0].1 else {
                                return Err(invalid("expected a stream table"));
                            };
                            let source = self.idx.resolve(file, src);
                            let table = source
                                .rsplit_once('.')
                                .filter(|(parent, _)| {
                                    parent.contains(':') && !self.map.tables.contains_key(&source)
                                })
                                .map_or(source.as_str(), |p| p.0);
                            let (col, _, _) = self.column(table, val.as_str().unwrap())?;
                            ctx.inputs.insert(format!("{slot}.by"), col);
                            ctx.grouped = true;
                            opts.insert(k.clone(), "true".into());
                            continue;
                        }
                        "count" if val.as_u64().unwrap_or(0) > 0 => ctx.grouped = true,
                        "ranks" if val.as_u64().unwrap_or(0) > 0 => (),
                        "resume" if val == "state" => (),
                        "follow" if val.is_boolean() => ctx.follow |= val == true,
                        _ => return Err(invalid(format!("invalid stream option {k}"))),
                    }
                    opts.insert(k.clone(), val.to_string());
                }
                let inner = self.bind(file, &a[0].1, &p.ty, &slot, ctx, true)?;
                Arg::Stream(Box::new(inner), opts)
            } else {
                self.arg(file, e, &p.ty, &slot, ctx)?
            };
            bound.insert(slot, arg);
        }
        for p in params {
            if !seen.contains(&p.name) && !p.default {
                return Err(invalid(format!("missing argument {}", p.name)));
            }
        }
        Ok(bound)
    }
    pub fn arg(&mut self, file: &str, e: &Expr, ty: &TypeSpec, slot: &str, ctx: &mut Args) -> Result<Arg> {
        self.bind(file, e, ty, slot, ctx, false)
    }
    fn bind(
        &mut self,
        file: &str,
        e: &Expr,
        ty: &TypeSpec,
        slot: &str,
        ctx: &mut Args,
        stream: bool,
    ) -> Result<Arg> {
        if let Expr::Ref(n) = e {
            let k = self.idx.resolve(file, n);
            if let Some(Item::Let(Binding { value: Expr::Call(f, a), .. })) = self.idx.defs.get(&k)
                && f == "secret"
            {
                return self.arg(file, &Expr::Call(f.clone(), a.clone()), ty, slot, ctx);
            }
        }
        if let Expr::Call(n, args) = e
            && n == "secret"
        {
            if let [(_, Expr::Literal(v))] = args.as_slice()
                && ty == &Str
            {
                let name: String = serde_json::from_str(v).map_err(|_| invalid("expected secret name"))?;
                if !name.is_empty() {
                    return Ok(Arg::Secret(name));
                }
            }
            return Err(invalid("expected secret name and string type"));
        }
        if let (Expr::List(items), List(inner)) = (e, strip(ty)) {
            return Ok(Arg::List(
                items
                    .iter()
                    .enumerate()
                    .map(|(i, e)| self.arg(file, e, inner, &format!("{slot}.{i}"), ctx))
                    .collect::<Result<_>>()?,
            ));
        }
        if let Named(name) = strip(ty) {
            let schema = self.idx.record(file, name)?;
            let mut fields = Map::new();
            for f in &schema {
                let sub = format!("{slot}.{}", f.name);
                let a = match e {
                    Expr::Ref(n) => {
                        self.arg(file, &Expr::Ref(format!("{n}.{}", f.name)), &f.ty, &sub, ctx)?
                    }
                    Expr::Record(items) if items.len() == schema.len() => {
                        let (_, v) = items
                            .iter()
                            .find(|(k, _)| k == &f.name)
                            .ok_or_else(|| invalid(format!("missing {sub}")))?;
                        self.arg(file, v, &f.ty, &sub, ctx)?
                    }
                    _ => return Err(invalid(format!("expected record {name}"))),
                };
                fields.insert(f.name.clone(), a);
            }
            return Ok(Arg::Record(name.clone(), fields));
        }
        if let Ok(v) = self.literal(file, e)
            && !v.is_array()
            && !v.is_object()
        {
            if !value::check(&v, ty) {
                return Err(invalid(format!("type mismatch for {slot}")));
            }
            return Ok(Arg::Literal(v.to_string()));
        }
        if let Expr::Ref(n) = e {
            let k = self.idx.resolve(file, n);
            let (input, actual, domain) = if let Some((parent, col)) = k.rsplit_once('.')
                && parent.contains(':')
            {
                self.column(parent, col)?
            } else {
                if !stream {
                    return Err(invalid(format!("qualify the column on {n}")));
                }
                let t = self.table(&k)?;
                if t.schema.len() != 1 || t.schema[0].name != "value" {
                    return Err(invalid(format!("qualify the column on {n}")));
                }
                self.column(&k, "value")?
            };
            if !ty.accepts(&actual) {
                return Err(invalid(format!("type mismatch for {slot} from {n}")));
            }
            ctx.inputs.insert(slot.into(), input);
            ctx.domains.push(domain);
            return Ok(Arg::Slot(slot.into()));
        }
        Err(invalid(format!("invalid argument {slot}")))
    }
    pub fn call(
        &mut self,
        k: &str,
        n: &str,
        args: &[(String, Expr)],
        domain: Option<InputRef>,
        key: Option<String>,
    ) -> Result<OpNode> {
        let (file, name) = split(k);
        let Operation { mut call, sig, actor } = self.operation(file, n)?;
        let mut ctx = Args::default();
        call.args = self.arguments(file, &sig.params, args, &mut ctx).map_err(|e| e.context(n))?;
        call.key = key;
        let stream = sig.params.iter().any(|p| p.stream);
        use ComputeShape::{Expand1ToN, ManyToMany, Map1To1, Reduce, Source};
        let shape = match (stream, sig.yields) {
            (true, true) => ManyToMany,
            (true, false) => Reduce,
            (false, true) if ctx.inputs.is_empty() => Source,
            (false, true) => Expand1ToN,
            (false, false) => Map1To1,
        };
        let domain = domain.or_else(|| {
            (shape == Map1To1).then(|| ctx.domains.iter().find(|r| !self.singleton(r)).cloned()).flatten()
        });
        if let Some(row) = domain {
            if shape != Map1To1 {
                return Err(invalid(format!("{k} requires a 1:1 op")));
            }
            for d in ctx.domains {
                if !self.same_domain(&row, &d) {
                    return Err(invalid(format!("unrelated row domains at {k}")));
                }
            }
            ctx.inputs.insert("row".into(), row);
        }
        if ctx.follow && ((shape == Reduce && !ctx.grouped) || !self.incremental(&ctx.inputs)) {
            return Err(invalid(format!("non-incremental follow at {k}")));
        }
        let mut outputs = Map::new();
        for (i, ty) in sig.returns.iter().enumerate() {
            let port = if sig.returns.len() == 1 {
                String::new()
            } else if let Named(s) = ty
                && sig.yields
            {
                s.clone()
            } else {
                i.to_string()
            };
            let schema = if let Named(s) = ty {
                self.idx.record(file, s)?
            } else {
                vec![Field::new("value", ty.clone())]
            };
            outputs.insert(port, schema);
        }
        let h = digest(
            "compute",
            [
                sig.hash,
                serde_json::to_string(&(&call.constructor, &call.args, &call.key, &actor))
                    .map_err(runtime)?,
            ],
        );
        let id = lineage(&h, &ctx.inputs);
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
    fn singleton(&self, r: &InputRef) -> bool {
        let OpKind::Compute { shape: ComputeShape::Reduce, call, .. } = &self.graph.nodes[&r.node].kind
        else {
            return false;
        };
        !call.args.values().any(|arg| matches!(arg, Arg::Stream(_, opts) if opts.contains_key("by") || opts.contains_key("count") || opts.get("ranks").is_some_and(|s|s!="1")))
    }
    fn same_domain(&self, target: &InputRef, other: &InputRef) -> bool {
        if self.singleton(other) {
            return true;
        }
        let mut r = target;
        while r != other {
            let node = &self.graph.nodes[&r.node];
            if !matches!(&node.kind,OpKind::Sql(s) if s.mask) {
                return false;
            }
            let Some(parent) = node.inputs.get("$in0") else { return false };
            r = parent;
        }
        true
    }
    fn incremental(&self, inputs: &Map<String, InputRef>) -> bool {
        inputs.values().all(|i| {
            let n = &self.graph.nodes[&i.node];
            match &n.kind {
                OpKind::Loop { .. } => false,
                OpKind::Sql(s) if !s.incremental => false,
                OpKind::Compute { shape: ComputeShape::Reduce, .. } => false,
                _ => self.incremental(&n.inputs),
            }
        })
    }
}
