use crate::{Arg, Binding, Compiler, Expr, Item, Map, Result, TypeSpec, invalid, leaf::Annotation, value};
use serde_json::Value;

// A folded alias has already contributed all transitive origins. Re-enter
// the same typed field binder as a direct literal, one container at a time.
fn expanded(v: Value) -> Expr {
    match v {
        Value::Array(values) => {
            Expr::List(values.into_iter().map(|v| Expr::Literal(v.to_string())).collect())
        }
        Value::Object(attrs) => {
            Expr::Record(attrs.into_iter().map(|(k, v)| (k, Expr::Literal(v.to_string()))).collect())
        }
        scalar => Expr::Literal(scalar.to_string()),
    }
}

impl Compiler<'_> {
    pub(super) fn constructor_arg(
        &mut self,
        file: &str,
        expr: &Expr,
        param: &Annotation,
        origins: &mut crate::Set<String>,
    ) -> Result<Arg> {
        match (param, expr) {
            (Annotation::Union(names), Expr::Ref(name)) => {
                let key = self.idx.resolve(file, name);
                let value = expanded(self.fold(file, expr, origins, None)?);
                if let Some(Item::Let(Binding { ty: Some(TypeSpec::Named(declared)), .. })) =
                    self.idx.defs.get(&key)
                {
                    let tag = self.idx.record_definition(crate::split(&key).0, declared)?.0;
                    if names.contains(tag) {
                        return self.constant(file, &value, &TypeSpec::Named(tag.clone()), origins);
                    }
                }
                self.constructor_arg(file, &value, param, origins)
            }
            (Annotation::Tuple(parts), Expr::Tuple(args)) if parts.len() == args.len() => {
                let items = parts
                    .iter()
                    .zip(args)
                    .map(|(p, e)| self.constructor_arg(file, e, p, origins))
                    .collect::<Result<_>>()?;
                Ok(Arg::Tuple(items))
            }
            (Annotation::Tuple(_), _) => Err(invalid("expected a matching tuple constant")),
            (Annotation::List(part), Expr::List(args)) => {
                let items = args
                    .iter()
                    .map(|e| self.constructor_arg(file, e, part, origins))
                    .collect::<Result<_>>()?;
                Ok(Arg::List(items))
            }
            _ => {
                let ty = self.container_type(file, expr, param, &Map::new())?;
                self.constant(file, expr, &ty, origins)
            }
        }
    }

    pub(crate) fn constant(
        &mut self,
        file: &str,
        expr: &Expr,
        ty: &TypeSpec,
        origins: &mut crate::Set<String>,
    ) -> Result<Arg> {
        use TypeSpec::Str;
        let secret = match expr {
            Expr::Ref(n) => match self.idx.defs.get(&self.idx.resolve(file, n)) {
                Some(Item::Let(Binding { value, .. })) => value,
                _ => expr,
            },
            _ => expr,
        };
        if let Expr::Call(name, args) = secret
            && name == "secret"
        {
            if let [(_, Expr::Literal(v))] = args.plain()?
                && ty == &Str
                && let Ok(name) = serde_json::from_str::<String>(v)
                && !name.is_empty()
            {
                return Ok(Arg::Secret(name));
            }
            return Err(invalid("expected secret name and string type"));
        }
        if let Some(record) =
            self.container(file, expr, ty, |c, e, ty, _| c.constant(file, e, ty, origins))?
        {
            return Ok(record);
        }
        let mut v = self.fold(file, expr, origins, None)?;
        if let TypeSpec::Tensor(shape) = ty.non_nullable()
            && v.is_array()
            && Self::validate_cell(&mut v, ty)
        {
            fn flatten(v: Value, out: &mut Vec<Value>) {
                match v {
                    Value::Array(items) => items.into_iter().for_each(|item| flatten(item, out)),
                    scalar => out.push(scalar),
                }
            }
            let mut values = Vec::new();
            flatten(v, &mut values);
            return Ok(Arg::Tensor(shape.clone(), Value::Array(values).to_string()));
        }
        if v.is_array() || v.is_object() {
            return self
                .container(file, &expanded(v), ty, |c, e, ty, _| c.constant(file, e, ty, origins))?
                .ok_or_else(|| invalid("constant type mismatch"));
        }
        if !value::check(&v, ty) {
            return Err(invalid("constant type mismatch"));
        }
        Ok(Arg::Literal(v.to_string()))
    }

    pub(super) fn alternative(
        &self,
        file: &str,
        names: &[String],
        compatible: impl Fn(&crate::Schema) -> bool,
    ) -> Result<TypeSpec> {
        let mut candidates = names
            .iter()
            .filter(|name| self.idx.leaf_record(file, name).is_ok_and(|fields| compatible(&fields)));
        match (candidates.next(), candidates.next()) {
            (Some(name), None) => Ok(TypeSpec::Named(name.clone())),
            _ => Err(invalid("expected one unambiguous record alternative for input")),
        }
    }

    pub(super) fn container_type(
        &self,
        file: &str,
        expr: &Expr,
        param: &Annotation,
        columns: &Map<String, TypeSpec>,
    ) -> Result<TypeSpec> {
        let (Expr::Record(items), Annotation::Union(names)) = (expr, param) else {
            return param.cell();
        };
        // Resolve once, without trying speculative bindings against the graph.
        self.alternative(file, names, |fields| {
            items.iter().all(|(key, _)| fields.iter().any(|f| f.name == *key))
                && fields.iter().all(|f| match items.iter().find(|(k, _)| *k == f.name) {
                    None => matches!(f.ty, TypeSpec::Nullable(_)),
                    Some(_) if columns.contains_key(&f.name) => f.ty.accepts(&columns[&f.name]),
                    Some((_, e)) => self
                        .literal(file, e)
                        .ok()
                        .is_none_or(|mut value| Self::validate_cell(&mut value, &f.ty)),
                })
        })
    }

    pub(super) fn container(
        &mut self,
        file: &str,
        expr: &Expr,
        ty: &TypeSpec,
        mut field: impl FnMut(&mut Self, &Expr, &TypeSpec, &str) -> Result<Arg>,
    ) -> Result<Option<Arg>> {
        match (expr, ty.non_nullable()) {
            (Expr::List(items), TypeSpec::List(inner)) => {
                let args = items
                    .iter()
                    .enumerate()
                    .map(|(i, e)| field(self, e, inner, &i.to_string()))
                    .collect::<Result<_>>()?;
                Ok(Some(Arg::List(args)))
            }
            (Expr::Record(items), record @ (TypeSpec::Named(_) | TypeSpec::Record(..))) => {
                let (name, schema) = self.idx.projection(file, record)?;
                let mut fields = Map::new();
                for f in schema.iter() {
                    let arg = match items.iter().find(|(k, _)| *k == f.name) {
                        Some((_, e)) => field(self, e, &f.ty, &f.name)?,
                        // Canonicalize omission and explicit none before hashing the call.
                        None if matches!(f.ty, TypeSpec::Nullable(_)) => Arg::Literal("null".into()),
                        None => return Err(invalid(format!("missing field {}", f.name))),
                    };
                    fields.insert(f.name.clone(), arg);
                }
                if let Some((key, _)) = items.iter().find(|(key, _)| !fields.contains_key(key)) {
                    return Err(invalid(format!("unknown field {key} in record {name}")));
                }
                Ok(Some(Arg::Record(name.into(), fields)))
            }
            _ => Ok(None),
        }
    }
}
