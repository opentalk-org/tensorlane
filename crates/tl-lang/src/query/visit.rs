use super::{
    Analysis, ControlFlow, Error, Expr, Ident, ObjectNamePart, Query, Result, VisitMut, VisitorMut,
    WindowType, invalid,
};

struct Rewrite<'a, 'b> {
    analysis: &'a mut Analysis<'b>,
    nested: usize,
}
impl VisitorMut for Rewrite<'_, '_> {
    type Break = Error;
    fn pre_visit_query(&mut self, q: &mut Query) -> ControlFlow<Error> {
        if self.nested == 0 {
            self.analysis.complex = true;
            if let Err(e) = self.analysis.bind_query(q) {
                return ControlFlow::Break(e);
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
                let name = match f.name.0.as_slice() {
                    [ObjectNamePart::Identifier(id)] => id.value.as_str(),
                    _ => "",
                };
                if name.eq_ignore_ascii_case("unnest") || name.eq_ignore_ascii_case("unnest_outer") {
                    return ControlFlow::Break(invalid("use a 1-to-N generator instead of UNNEST"));
                }
                self.analysis.complex = true;
                self.analysis.global |= name.eq_ignore_ascii_case("median")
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
            let new = match column {
                Ok(c) => c,
                Err(e) => return ControlFlow::Break(e),
            };
            *e = Expr::Identifier(Ident::new(new));
        }
        ControlFlow::Continue(())
    }
}

impl Analysis<'_> {
    pub(super) fn rewrite(&mut self, e: &mut impl VisitMut) -> Result<()> {
        let mut visitor = Rewrite { analysis: self, nested: 0 };
        match e.visit(&mut visitor) {
            ControlFlow::Continue(()) => Ok(()),
            ControlFlow::Break(err) => Err(err),
        }
    }
}
