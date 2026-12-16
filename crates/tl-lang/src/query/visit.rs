use super::{
    Analysis, BinaryOperator, ControlFlow, Error, Expr, Ident, ObjectNamePart, Query, Result, TypeSpec,
    Value, VisitMut, VisitorMut, WindowType, invalid,
};

struct Rewrite<'a, 'b> {
    analysis: &'a mut Analysis<'b>,
    nested: usize,
    first_type: Option<TypeSpec>,
}
impl VisitorMut for Rewrite<'_, '_> {
    type Break = Error;
    fn pre_visit_query(&mut self, q: &mut Query) -> ControlFlow<Error> {
        if self.nested == 0 {
            self.analysis.complex = true;
            match self.analysis.analyze(q) {
                Ok(schema) => {
                    if let Some(first) = schema.first() {
                        self.first_type.get_or_insert(first.ty.clone());
                    }
                }
                Err(e) => return ControlFlow::Break(e),
            }
        }
        self.nested += 1;
        ControlFlow::Continue(())
    }
    fn post_visit_query(&mut self, _: &mut Query) -> ControlFlow<Error> {
        self.nested -= 1;
        ControlFlow::Continue(())
    }
    fn pre_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<Error> {
        if self.nested != 0 {
            return ControlFlow::Continue(());
        }
        let column = match e {
            Expr::Identifier(i) => Some(self.analysis.column(None, &i.value)),
            Expr::CompoundIdentifier(ids) => match ids.as_slice() {
                [a, c] => Some(self.analysis.column(Some(&a.value), &c.value)),
                _ => return ControlFlow::Break(invalid(format!("invalid SQL column {e}"))),
            },
            Expr::Function(f) => {
                let name = f.name.to_string().to_ascii_lowercase();
                if name == "unnest" {
                    return ControlFlow::Break(invalid("UNNEST is forbidden in SQL views"));
                }
                self.analysis.complex = true;
                self.analysis.global |= name == "median"
                    || match &f.over {
                        Some(WindowType::WindowSpec(w)) => {
                            w.partition_by.is_empty()
                                && !w
                                    .window_name
                                    .as_ref()
                                    .is_some_and(|id| self.analysis.partitioned(&id.value))
                        }
                        Some(WindowType::NamedWindow(id)) => !self.analysis.partitioned(&id.value),
                        None => false,
                    };
                for part in &mut f.name.0 {
                    if let ObjectNamePart::Identifier(id) = part
                        && id.quote_style.is_none()
                    {
                        id.value.make_ascii_lowercase();
                    }
                }
                None
            }
            _ => None,
        };
        if let Some(column) = column {
            let (new, ty) = match column {
                Ok(c) => c,
                Err(e) => return ControlFlow::Break(e),
            };
            self.first_type.get_or_insert(ty);
            *e = Expr::Identifier(Ident::new(new));
        }
        ControlFlow::Continue(())
    }
}

impl Analysis<'_> {
    pub(super) fn rewrite(&mut self, e: &mut impl VisitMut) -> Result<Option<TypeSpec>> {
        let mut visitor = Rewrite { analysis: self, nested: 0, first_type: None };
        if let ControlFlow::Break(e) = e.visit(&mut visitor) {
            return Err(e);
        }
        Ok(visitor.first_type)
    }

    /// The optional logical validator replaces this projection for complex
    /// expressions. Standalone editor analysis only propagates source types
    /// and known result families. No SQL evaluation takes place here.
    pub(super) fn project_type(&mut self, e: &mut Expr) -> Result<TypeSpec> {
        use TypeSpec::{Bool, Float, Int, List, Nullable, Str};
        let input = self.rewrite(e)?;
        match e {
            Expr::Identifier(_) => (),
            Expr::Value(_) => self.projects_literal = true,
            _ => self.complex = true,
        }
        Ok(match e {
            Expr::Value(value) => match &value.value {
                Value::Number(n, _) if n.parse::<i64>().is_ok() => Int,
                Value::Number(_, _) => Float,
                Value::Boolean(_) => Bool,
                Value::Null => Nullable(Box::new(Str)),
                _ => Str,
            },
            Expr::Function(f) => match f.name.to_string().as_str() {
                "count" | "row_number" | "rank" | "dense_rank" | "length" => Int,
                "avg" | "median" | "stddev" => Float,
                "array_agg" => List(Box::new(input.unwrap_or(Str))),
                _ => input.unwrap_or(Str),
            },
            Expr::BinaryOp {
                op:
                    BinaryOperator::Eq
                    | BinaryOperator::NotEq
                    | BinaryOperator::Lt
                    | BinaryOperator::LtEq
                    | BinaryOperator::Gt
                    | BinaryOperator::GtEq
                    | BinaryOperator::Or
                    | BinaryOperator::And,
                ..
            } => Bool,
            Expr::InSubquery { .. }
            | Expr::InList { .. }
            | Expr::Exists { .. }
            | Expr::IsNull(_)
            | Expr::IsNotNull(_) => Bool,
            _ => input.unwrap_or(Str),
        })
    }
}
