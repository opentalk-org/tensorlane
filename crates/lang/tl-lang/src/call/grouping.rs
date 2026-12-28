//! Resolve clauses after binding arguments. A grouping column contributes a
//! dependency slot, never an additional argument or a new driving domain.
use super::{Bindings, CallSpec, Clause, Compiler, InvocationScope, Result, invalid, key_type};
use crate::{Field, Set};

impl Compiler<'_> {
    pub(super) fn invocation_scope(
        &mut self,
        file: &str,
        clause: &Clause,
        ctx: &mut Bindings,
    ) -> Result<InvocationScope> {
        use InvocationScope::*;
        let n = ctx.domains.len();
        if ctx.domains.keys().any(|domain| ctx.shared.contains(domain)) {
            return Err(invalid("all arguments from a grouped domain require collection parameters"));
        }
        match clause {
            Clause::Rows => Ok(if ctx.row.is_some() { Row } else { Once }),
            _ if n == 0 => Err(invalid("collection scope requires a driving table or column")),
            Clause::GroupAll if n == 1 => Ok(Global),
            Clause::CogroupAll if n >= 2 => Ok(Global),
            Clause::CogroupAll => Err(invalid("cogroup all requires at least two independent domains")),
            Clause::GroupAll => Err(invalid("group all requires one domain. Use cogroup all")),
            Clause::CogroupBy(components) => {
                if n < 2 {
                    return Err(invalid("cogroup by needs at least two independent row domains"));
                }
                self.group_keys(file, ctx, components.iter().map(Vec::as_slice))?;
                Ok(Keyed { keys: components.len() as u32 })
            }
            _ if n > 1 => Err(invalid("group by, @batch and @ranks require one row domain")),
            Clause::GroupBy(columns, window) => {
                self.group_keys(file, ctx, columns.iter().map(std::slice::from_ref))?;
                let keys = columns.len() as u32;
                Ok(match window {
                    Some(count) => Window { keys, count: *count },
                    None => Keyed { keys },
                })
            }
            Clause::Window(count) => Ok(Window { keys: 0, count: *count }),
            Clause::Ranks(count) => {
                Ok(Ranks { count: *count, assignment: tl_graph::RankAssignment::RoundRobinV1 })
            }
        }
    }

    fn group_keys<'a>(
        &mut self,
        file: &str,
        ctx: &mut Bindings,
        components: impl Iterator<Item = &'a [String]>,
    ) -> Result<()> {
        let mut used = Set::new();
        for (i, chain) in components.enumerate() {
            if chain.len() != ctx.domains.len() {
                return Err(invalid("each equality must include every driving domain exactly once"));
            }
            let mut expected = None;
            for column in chain {
                let (table, name) =
                    column.rsplit_once('.').ok_or_else(|| invalid("qualify grouping column"))?;
                let table = self.idx.resolve(file, table);
                let (col, ty, _) = self.column(&table, name)?;
                self.map.tables[&table].collect_origins(&mut ctx.origins, [name]);
                let domain = ctx.domains.get(self.origin(&table)).ok_or_else(|| {
                    invalid(format!("grouping column {column} is outside the driving domains"))
                })?;
                if !key_type(&ty) || expected.as_ref().is_some_and(|t| t != &ty) {
                    return Err(invalid(format!("incompatible grouping column {column}")));
                }
                if expected.is_none() {
                    if ctx.keys.iter().any(|f| f.name == name) {
                        return Err(invalid(format!(
                            "duplicate output grouping column {name}. Rename it in SQL"
                        )));
                    }
                    ctx.keys.push(Field::new(name, ty.clone()));
                }
                expected = Some(ty);
                if !used.insert((domain, col.clone())) {
                    return Err(invalid(format!("duplicate grouping column {column}")));
                }
                if ctx.inputs.insert(CallSpec::group_slot(domain, i), col).is_some() {
                    return Err(invalid("repeated domain in equality chain"));
                }
            }
        }
        Ok(())
    }
}
