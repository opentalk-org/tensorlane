//! Cache SQL is bound against schemas only. A subquery always reads from
//! the seed commit even when the working tree has changed or renamed it.
use tl_core::{Error, Map, Result, Set, invalid};
use tl_graph::{Field, NodeId, Schema, SourceMap, TypeSpec};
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
    pub fn bind(self, names: &SourceMap, prior: Option<&SourceMap>) -> Result<Set<(NodeId, String)>> {
        let mut lookups = Set::new();
        for Predicate { target, expression, inputs } in self.checks {
            let (path, table) = names
                .tables
                .get_key_value(target)
                .or_else(|| names.tables.get_key_value(target.rsplit_once('.')?.0))
                .ok_or_else(|| invalid(format!("unknown cache target {target}")))?;
            let mut schemas = Map::from([("__target".into(), schema(&table.schema))]);
            for name in inputs {
                let missing = || Error::VersionGone(format!("no stored starting view for {name}"));
                let archived = prior.ok_or_else(missing)?;
                let input = archived
                    .tables
                    .get(&name)
                    .filter(|t| !t.ephemeral && t.temp.is_empty())
                    .ok_or_else(missing)?;
                for reference in archived.target(&name).ok_or_else(missing)? {
                    lookups.insert((reference.node.clone(), reference.port.clone().unwrap_or_default()));
                }
                schemas.insert(name, schema(&input.schema));
            }
            let escaped = path.replace('"', "\"\"");
            let query = format!("SELECT 1 AS checked FROM __target AS \"{escaped}\" WHERE ({expression}\n)");
            tl_sql::validate_view(&query, &schemas).map_err(|e| e.context(target))?;
        }
        Ok(lookups)
    }
}

fn schema(fields: &Schema) -> Schema {
    let mut fields = fields.clone();
    fields.push(Field::new("_pos", TypeSpec::Int));
    for name in ["_id", "_job", "_parent", "_call", "_cursor", "_source"] {
        fields.push(Field::new(name, TypeSpec::Str));
    }
    fields
}
