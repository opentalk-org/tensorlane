//! Collect possible column references before binding a source. This avoids
//! descending into unrelated computed columns that can themselves use the
//! view being compiled. Exact resolution and pruning happen in scope.rs.
use super::{
    ControlFlow, Expr, JoinConstraint, JoinOperator, Map, ObjectNamePart, Query, Result, Select, SelectItem,
    SelectItemQualifiedWildcardKind, Set, TableFactor, Token, Visit, Visitor, interpolate, statement,
};

#[derive(Default)]
pub(crate) struct Dependencies {
    pub names: Vec<String>,
    pub relations: Set<usize>,
    unqualified: Set<String>,
    qualified: Map<String, Set<String>>,
    aliases: Map<String, Set<String>>,
    sort_aliases: Vec<Set<String>>,
}
impl Dependencies {
    /// Only resolve an alias when it refers to a single input in this query.
    pub(crate) fn source_for(&self, alias: &str, field: &str) -> Option<&str> {
        if !self.qualified.get(alias)?.contains(field) {
            return None;
        }
        let mut sources = self.aliases.iter().filter(|(_, names)| names.contains(alias));
        let (source, _) = sources.next()?;
        sources.next().is_none().then_some(source)
    }

    pub fn needs(&self, source: &str, column: &str) -> bool {
        self.unqualified.contains("*")
            || self.unqualified.contains(column)
            || self
                .aliases
                .get(source)
                .into_iter()
                .flatten()
                .any(|a| self.qualified.get(a).is_some_and(|s| s.contains("*") || s.contains(column)))
    }

    fn relation(&mut self, r: &TableFactor) {
        if let TableFactor::Table { name, alias, .. } = r
            && let Some(id) = name.0.first().and_then(ObjectNamePart::as_ident)
            && let Some(i) = id.value.strip_prefix("$arg").and_then(|s| s.parse::<usize>().ok())
            && let Some(source) = self.names.get(i)
        {
            self.relations.insert(i);
            let Some(alias) = alias else { return };
            if !alias.columns.is_empty() {
                self.unqualified.insert("*".into());
            }
            self.aliases.entry(source.clone()).or_default().insert(alias.name.value.clone());
        }
    }
}

impl Visitor for Dependencies {
    type Break = ();
    fn pre_visit_query(&mut self, _: &Query) -> ControlFlow<()> {
        self.sort_aliases.push(Set::new());
        ControlFlow::Continue(())
    }
    fn post_visit_query(&mut self, _: &Query) -> ControlFlow<()> {
        self.sort_aliases.pop();
        ControlFlow::Continue(())
    }
    // The visitor leaves SELECT before visiting the enclosing ORDER BY.
    // Pulling in a shadowed computed column can create a false cycle.
    fn post_visit_select(&mut self, select: &Select) -> ControlFlow<()> {
        let aliases = self.sort_aliases.last_mut().unwrap();
        for item in &select.projection {
            if let SelectItem::ExprWithAlias { alias, .. } = item {
                aliases.insert(alias.value.clone());
            }
        }
        ControlFlow::Continue(())
    }
    fn pre_visit_expr(&mut self, e: &Expr) -> ControlFlow<()> {
        match e {
            Expr::Identifier(id)
                if !id.value.starts_with("$arg")
                    && !self.sort_aliases.last().unwrap().contains(&id.value) =>
            {
                self.unqualified.insert(id.value.clone());
            }
            Expr::CompoundIdentifier(ids) if ids.len() == 2 => {
                self.qualified.entry(ids[0].value.clone()).or_default().insert(ids[1].value.clone());
            }
            _ => (),
        }
        ControlFlow::Continue(())
    }
    fn pre_visit_select(&mut self, s: &Select) -> ControlFlow<()> {
        for t in &s.from {
            self.relation(&t.relation);
            for join in &t.joins {
                self.relation(&join.relation);
                use JoinOperator::{FullOuter, Inner, Join, Left, LeftOuter, Right, RightOuter};
                if let Join(c) | Left(c) | LeftOuter(c) | Right(c) | RightOuter(c) | Inner(c) | FullOuter(c) =
                    &join.join_operator
                    && let JoinConstraint::Using(keys) = c
                {
                    for k in keys {
                        if let Some(i) = k.0.first().and_then(ObjectNamePart::as_ident) {
                            self.unqualified.insert(i.value.clone());
                        }
                    }
                }
            }
        }
        for item in &s.projection {
            match item {
                SelectItem::Wildcard(_) => {
                    self.unqualified.insert("*".into());
                }
                SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(t), _) => {
                    if let Some(alias) = t.0.first().and_then(ObjectNamePart::as_ident) {
                        self.qualified.entry(alias.value.clone()).or_default().insert("*".into());
                    }
                }
                _ => (),
            }
        }
        ControlFlow::Continue(())
    }
}

pub(crate) fn dependencies(src: &str) -> Result<Dependencies> {
    let mut fields = Dependencies::default();
    let tokens = interpolate(src, |bound, name| {
        bound.push(Token::make_word(&format!("$arg{}", fields.names.len()), Some('"')));
        fields.names.push(name);
        Ok(())
    })?;
    let stmt = statement(tokens)?;
    let _ = Visit::visit(&stmt, &mut fields);
    Ok(fields)
}
