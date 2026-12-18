use crate::{
    Arg, Binding, Compiler, ComputeShape, Expr, InputRef, Item, Map, OpKind, Result, Set, TypeSpec, invalid,
    leaf::{Annotation, Param, Passing},
    strip,
};
use tl_graph::{Delivery, InvocationScope, Projection};

#[derive(Default)]
pub(super) struct Bindings {
    pub inputs: Map<String, InputRef>,
    pub keys: crate::Schema,
    pub shared: Set<String>,
    pub row: Option<(String, InputRef)>,
    pub domains: Map<String, String>,
    pub batch: Option<bool>,
}

struct Source {
    table: String,
    row: InputRef,
    column: Option<(InputRef, TypeSpec)>,
}

impl Source {
    fn element(&self, ty: &TypeSpec) -> bool {
        match &self.column {
            Some((_, actual)) => ty.accepts(actual),
            None => matches!(strip(ty), TypeSpec::Named(_)),
        }
    }

    fn delivery<'a>(
        &self,
        ty: &'a Annotation,
        collection: bool,
        side: Option<Delivery>,
    ) -> Result<(Delivery, &'a Annotation)> {
        use Delivery::*;
        Ok(match (side, collection, ty) {
            (Some(Broadcast), _, Annotation::List(inner)) => (Broadcast, inner),
            (Some(Latest), _, _) => (Latest, ty),
            (Some(Value), _, _) => (Value, ty),
            (None, true, Annotation::Iterator(inner)) => (Iterator, inner),
            (None, true, Annotation::List(inner)) => (List, inner),
            (None, false, _) if self.scalar(ty) => (Row, ty),
            (None, false, Annotation::List(inner)) => (Batch, inner),
            _ => {
                return Err(invalid(
                    "incompatible invocation scope: grouped inputs require list[T] or Iterator[T]",
                ));
            }
        })
    }

    fn scalar(&self, ty: &Annotation) -> bool {
        matches!(ty, Annotation::Union(_)) && self.column.is_none()
            || ty.cell().is_ok_and(|t| self.element(&t))
    }
}

impl Compiler<'_> {
    fn data_source(&mut self, file: &str, name: &str, param: &Annotation) -> Result<Source> {
        let table = self.idx.resolve(file, name);
        if !self.idx.defs.contains_key(&table)
            && !self.map.tables.contains_key(&table)
            && let Some((parent, col)) = table.rsplit_once('.')
            && parent.contains(':')
        {
            // A qualified loop export can itself be a table.
            if matches!(self.idx.defs.get(parent), Some(Item::Let(Binding { value: Expr::Loop { .. }, .. })))
            {
                self.table(parent)?;
            }
            if !self.map.tables.contains_key(&table) {
                let (input, ty, row) = self.column(parent, col)?;
                return Ok(Source { table: parent.into(), row, column: Some((input, ty)) });
            }
        }
        if let Some(Item::Let(b)) = self.idx.defs.get(&table).cloned() {
            self.base(&table, &b)?;
        } else {
            self.table(&table)?;
        }
        let t = &self.map.tables[&table];
        let mut element = param;
        while let Annotation::List(inner) | Annotation::Iterator(inner) = element {
            element = inner;
        }
        let record = matches!(element, Annotation::Union(_))
            || matches!(element,Annotation::Cell(ty) if matches!(strip(ty), TypeSpec::Named(_)));
        let column = if let [field] = t.schema.as_slice()
            && field.name == "value"
            && (!record || param.cell().is_ok_and(|ty| ty.accepts(&field.ty)))
            && !matches!(self.idx.defs.get(&table),
                Some(Item::Let(Binding {value:Expr::Extend{cols,..},..})) if !cols.is_empty())
        {
            Some((t.columns["value"].clone(), field.ty.clone()))
        } else if record {
            None
        } else {
            return Err(invalid(format!("qualify the column on {name} or accept a record")));
        };
        Ok(Source { table, row: t.row.clone(), column })
    }

    fn project(
        &mut self,
        file: &str,
        src: Source,
        ty: &TypeSpec,
        slot: &str,
        ctx: &mut Bindings,
        latest: Option<&str>,
    ) -> Result<Projection> {
        if let Some(name) = latest {
            let table = &self.map.tables[&src.table];
            if table.ephemeral
                || src.column.is_some() && name.rsplit_once('.').is_some_and(|(_, c)| table.temp.contains(c))
            {
                return Err(invalid(format!("latest requires a committed input, {name} is temp")));
            }
        }
        if let Some((input, _)) = src.column {
            ctx.inputs.insert(slot.into(), input);
            return Ok(Projection::Slot(slot.into()));
        }
        let TypeSpec::Named(name) = strip(ty) else { return Err(invalid("expected record")) };
        let mut fields = Map::new();
        for f in self.idx.record(file, name)? {
            let (input, actual, _) = self.column(&src.table, &f.name)?;
            if let Some(table) = latest
                && self.map.tables[&src.table].temp.contains(&f.name)
            {
                return Err(invalid(format!(
                    "latest requires a committed input, {table}.{} is temp",
                    f.name
                )));
            }
            if !f.ty.accepts(&actual) {
                return Err(invalid(format!("type mismatch for {slot}.{}", f.name)));
            }
            let sub = format!("{slot}.{}", f.name);
            ctx.inputs.insert(sub.clone(), input);
            fields.insert(f.name, sub);
        }
        Ok(Projection::Record(name.clone(), fields))
    }

    fn element_type(&self, file: &str, src: &Source, ty: &Annotation) -> Result<TypeSpec> {
        let Annotation::Union(names) = ty else { return ty.cell() };
        let declared = match self.idx.defs.get(&src.table) {
            Some(Item::Let(Binding { ty: Some(TypeSpec::Named(n)), .. }))
            | Some(Item::External(_, crate::syntax::ExternalSchema::Named(n))) => Some(n),
            _ => src.row.port.as_ref(),
        };
        if let Some(name) = declared
            && names.contains(name)
        {
            return Ok(TypeSpec::Named(name.clone()));
        }
        let schema = &self.map.tables[&src.table].schema;
        let mut candidates = names.iter().filter(|name| {
            self.idx.record(file, name).is_ok_and(|fields| {
                fields
                    .iter()
                    .all(|f| schema.iter().any(|actual| f.name == actual.name && f.ty.accepts(&actual.ty)))
            })
        });
        match (candidates.next(), candidates.next()) {
            (Some(name), None) => Ok(TypeSpec::Named(name.clone())),
            _ => Err(invalid("expected one unambiguous record alternative for input")),
        }
    }

    fn bind(
        &mut self,
        file: &str,
        expr: &Expr,
        param: &Annotation,
        slot: &str,
        collection: bool,
        ctx: &mut Bindings,
    ) -> Result<Arg> {
        use Delivery::*;
        if let Annotation::Tuple(parts) = param {
            let Expr::Tuple(exprs) = expr else {
                return Err(invalid("expected explicitly paired input"));
            };
            if collection || exprs.len() != parts.len() {
                return Err(invalid("incompatible paired argument"));
            }
            let args: Vec<Arg> = parts
                .iter()
                .zip(exprs)
                .enumerate()
                .map(|(i, (ty, e))| self.bind(file, e, ty, &format!("{slot}.{i}"), false, ctx))
                .collect::<Result<_>>()?;
            if args.iter().any(|a| matches!(a, Arg::Input { delivery: Batch | Latest | Broadcast, .. })) {
                return Err(invalid("batch and side inputs require a direct argument"));
            }
            return Ok(Arg::Tuple(args));
        }
        if !collection && matches!(expr, Expr::Record(_) | Expr::List(_)) {
            let item = self.container(file, expr, &param.cell()?, |c, e, ty, name| {
                let part = Annotation::Cell(ty.clone());
                let arg = c.bind(file, e, &part, &format!("{slot}.{name}"), collection, ctx)?;
                if matches!(arg, Arg::Input { delivery: Batch | Latest | Broadcast, .. }) {
                    return Err(invalid("batch and side inputs require a direct argument"));
                }
                Ok(arg)
            })?;
            if let Some(arg) = item {
                return Ok(arg);
            }
        }
        let (name, mut side) = match expr {
            Expr::Call(n, args) if matches!(n.as_str(), "broadcast" | "latest") => {
                let Expr::Ref(name) = &args.args[0].1 else { unreachable!() };
                (name, Some(if n == "broadcast" { Broadcast } else { Latest }))
            }
            Expr::Ref(n)
                if !matches!(
                    self.idx.defs.get(&self.idx.resolve(file,n)),
                    Some(Item::Let(Binding {value:Expr::Call(f,_),..})) if f == "secret"
                ) =>
            {
                (n, None)
            }
            _ => return self.constant(file, expr, &param.cell()?),
        };
        let src = self.data_source(file, name, param)?;
        if side.is_none()
            && src.scalar(param)
            && self.singleton(&src.row)
            && !ctx.row.as_ref().is_some_and(|(origin, _)| origin == self.origin(&src.table))
        {
            ctx.shared.insert(self.origin(&src.table).to_owned());
            side = Some(Value);
        }
        let (delivery, ty) = src.delivery(param, collection, side)?;
        let ty = self.element_type(file, &src, ty)?;
        if !src.element(&ty) {
            return Err(invalid(format!("type mismatch for {slot}")));
        }
        let domain = match delivery {
            Row | Batch => {
                let batch = delivery == Batch;
                if ctx.batch.replace(batch).is_some_and(|old| old != batch) {
                    return Err(invalid("all row arguments must agree on batch delivery"));
                }
                let origin = self.origin(&src.table);
                let (target, _) = ctx.row.get_or_insert_with(|| (origin.into(), src.row.clone()));
                if !self.same_domain(target, origin) {
                    return Err(invalid("unrelated row domains"));
                }
                "row".to_owned()
            }
            List | Iterator => {
                let next = ctx.domains.len();
                ctx.domains
                    .entry(self.origin(&src.table).into())
                    .or_insert_with(|| format!("group:{next}"))
                    .clone()
            }
            Broadcast | Latest | Value => format!("side:{slot}"),
        };
        ctx.inputs.entry(domain.clone()).or_insert_with(|| src.row.clone());
        let value = self.project(file, src, &ty, slot, ctx, (delivery == Latest).then_some(name))?;
        Ok(Arg::Input { value, domain, delivery })
    }

    pub(super) fn arguments(
        &mut self,
        file: &str,
        params: &[Param],
        args: &[(String, Expr)],
        scope: Option<&crate::syntax::Clause>,
        ctx: &mut Bindings,
    ) -> Result<Map<String, Arg>> {
        let mut seen = Set::new();
        let mut bound = Map::new();
        // Number domains in canonical argument order, regardless of kwargs spelling.
        let mut ordered: Vec<_> = args.iter().collect();
        ordered.sort_by_key(|(name, _)| name);
        for (i, (name, e)) in ordered.into_iter().enumerate() {
            let (p, slot) = if name.is_empty() {
                (params.get(i), format!("pos:{i}"))
            } else {
                (params.iter().find(|p| &p.name == name), format!("kw:{name}"))
            };
            let p = p.ok_or_else(|| invalid(format!("unexpected argument {slot}")))?;
            if matches!((p.passing, name.is_empty()), (Passing::Keyword, true) | (Passing::Positional, false))
            {
                return Err(invalid(format!("invalid argument position for {}", p.name)));
            }
            if !seen.insert(&p.name) {
                return Err(invalid(format!("duplicate argument {}", p.name)));
            }
            let arg = match scope {
                Some(scope) => {
                    self.bind(file, e, &p.ty, &slot, *scope != crate::syntax::Clause::Rows, ctx)?
                }
                None => self.constant(file, e, &p.ty.cell()?)?,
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

    pub(crate) fn singleton(&self, r: &InputRef) -> bool {
        let node = &self.graph.nodes[&r.node];
        if node.routes_alternatives() {
            return false;
        }
        match &node.kind {
            OpKind::Input(crate::InputSpec::Inline(rows)) => rows.len() == 1,
            OpKind::Compute { shape: ComputeShape::Once, .. } => true,
            OpKind::Compute { shape: ComputeShape::Reduce, call, .. } => {
                call.scope == InvocationScope::Global
            }
            OpKind::Compute { shape: ComputeShape::Map1To1, .. } => self.singleton(&node.inputs["row"]),
            _ => false,
        }
    }

    fn same_domain<'a>(&'a self, mut target: &'a str, other: &str) -> bool {
        while target != other {
            let Some(parent) = self.masks.get(target) else { return false };
            target = parent;
        }
        true
    }
}
