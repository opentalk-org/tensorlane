use crate::{Arg, Binding, Compiler, Expr, Item, Map, Result, TypeSpec, invalid, strip, value};
impl Compiler<'_> {
    pub(crate) fn constant(&mut self, file: &str, expr: &Expr, ty: &TypeSpec) -> Result<Arg> {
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
        if let Some(record) = self.container(file, expr, ty, |c, e, ty, _| c.constant(file, e, ty))? {
            return Ok(record);
        }
        let v = self.literal(file, expr)?;
        if v.is_array() || v.is_object() || !value::check(&v, ty) {
            return Err(invalid("constant type mismatch"));
        }
        Ok(Arg::Literal(v.to_string()))
    }

    pub(super) fn container(
        &mut self,
        file: &str,
        expr: &Expr,
        ty: &TypeSpec,
        mut field: impl FnMut(&mut Self, &Expr, &TypeSpec, &str) -> Result<Arg>,
    ) -> Result<Option<Arg>> {
        match (expr, strip(ty)) {
            (Expr::List(items), TypeSpec::List(inner)) => {
                let args = items
                    .iter()
                    .enumerate()
                    .map(|(i, e)| field(self, e, inner, &i.to_string()))
                    .collect::<Result<_>>()?;
                Ok(Some(Arg::List(args)))
            }
            (Expr::Record(items), TypeSpec::Named(name)) => {
                let schema = self.idx.record(file, name)?;
                if items.len() != schema.len() {
                    return Err(invalid(format!("expected record {name}")));
                }
                let mut fields = Map::new();
                for f in schema {
                    let (_, e) = items
                        .iter()
                        .find(|(k, _)| *k == f.name)
                        .ok_or_else(|| invalid(format!("missing field {}", f.name)))?;
                    let arg = field(self, e, &f.ty, &f.name)?;
                    fields.insert(f.name, arg);
                }
                Ok(Some(Arg::Record(name.clone(), fields)))
            }
            _ => Ok(None),
        }
    }
}
