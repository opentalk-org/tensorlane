//! Cache SQL is bound against schemas only. A subquery always reads from
//! the seed commit even when the working tree has changed or renamed it.
use tl_core::{Error, Map, Result, Set, invalid};
use tl_graph::{Field, NodeId, PortRef, SYSTEM_COLUMNS, Schema, SourceMap};
use tl_plan::CacheStatement;

struct Predicate<'a> {
    target: &'a str,
    expression: &'a str,
    inputs: Set<String>,
}

#[derive(Default)]
pub(super) struct Rules<'a> {
    pub history: bool,
    checks: Vec<Predicate<'a>>,
}

pub(super) fn inspect(program: Option<&str>) -> Result<Rules<'_>> {
    let mut rules = Rules::default();
    let Some(program) = program else { return Ok(rules) };
    for rule in tl_plan::parse_cache(program)? {
        match rule {
            CacheStatement::Keep { .. } => rules.history = true,
            CacheStatement::Refresh { target, predicate: Some(expression), .. } => {
                let inputs = tl_sql::predicate_inputs(expression)?;
                rules.history |= !inputs.is_empty();
                rules.checks.push(Predicate { target, expression, inputs });
            }
            _ => {}
        }
    }
    Ok(rules)
}

impl Rules<'_> {
    pub fn bind(
        &self,
        names: &SourceMap,
        prior: Option<&SourceMap>,
        origins: &mut Set<String>,
    ) -> Result<Set<(NodeId, String)>> {
        let mut lookups = Set::new();
        for &Predicate { target, expression, ref inputs } in &self.checks {
            let (path, table) = names
                .tables
                .get_key_value(target)
                .or_else(|| names.tables.get_key_value(target.rsplit_once('.')?.0))
                .ok_or_else(|| invalid(format!("unknown cache target {target}")))?;
            if table.ephemeral {
                return Err(invalid(format!("temporary cache target {target}")));
            }
            let mut schemas = Map::from([("__target".into(), schema(table))]);
            for name in inputs {
                let missing = || Error::VersionGone(format!("no stored starting view for {name}"));
                let archived = prior.ok_or_else(missing)?;
                if archived.unresolved.contains(name) {
                    return Err(missing());
                }
                let input = archived
                    .tables
                    .get(name)
                    .filter(|t| !t.ephemeral && t.temp.is_empty())
                    .ok_or_else(missing)?;
                if !archived.unresolved.is_empty()
                    && input
                        .columns
                        .keys()
                        .any(|field| archived.unresolved.contains(&format!("{name}.{field}")))
                {
                    return Err(missing());
                }
                for reference in archived.target(name).ok_or_else(missing)? {
                    lookups.insert((reference.node.clone(), reference.port.clone().unwrap_or_default()));
                }
                schemas.insert(name.clone(), schema(input));
            }
            let fields =
                tl_sql::predicate_columns(path, expression, &schemas).map_err(|e| e.context(target))?;
            table.collect_origins(origins, fields.iter().map(String::as_str));
        }
        Ok(lookups)
    }
}

fn schema(table: &PortRef) -> Schema {
    let mut fields: Schema = table.schema.iter().filter(|f| !table.temp.contains(&f.name)).cloned().collect();
    fields.extend(SYSTEM_COLUMNS.map(|(name, ty)| Field::new(name, ty)));
    fields
}
