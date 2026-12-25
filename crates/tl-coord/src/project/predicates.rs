//! Cache SQL is bound against schemas only. A subquery always reads from
//! the seed commit even when the working tree has changed or renamed it.
use tl_core::{Error, Map, Result, Set, invalid};
use tl_graph::{Field, NodeId, PortRef, SYSTEM_COLUMNS, Schema, SourceMap};
use tl_plan::{CacheRule, CacheStatement, PlanRequest};

struct Predicate<'a> {
    target: &'a str,
    expression: &'a str,
    inputs: Set<String>,
    normalized: Option<String>,
    /// The filter as a row lookup in the stored target, when it may read a
    /// column that another operation computed.
    lookup: Option<Lookup>,
}

struct Lookup {
    table: String,
    predicate: String,
}

impl Predicate<'_> {
    fn sql(&self) -> &str {
        self.normalized.as_deref().unwrap_or(self.expression)
    }
}

#[derive(Default)]
pub(super) struct Rules<'a> {
    pub history: bool,
    alias: String,
    checks: Vec<Predicate<'a>>,
}

pub(super) fn inspect<'a>(program: Option<&'a str>, names: &SourceMap) -> Result<Rules<'a>> {
    let mut rules = Rules::default();
    let Some(program) = program else { return Ok(rules) };
    for rule in tl_plan::parse_cache(program)? {
        match rule {
            CacheStatement::Keep { .. } => rules.history = true,
            CacheStatement::Refresh { target, predicate: Some(expression), .. } => {
                // A loop may expose an output whose table name contains a dot.
                let path = if names.tables.contains_key(target) {
                    target
                } else {
                    target.rsplit_once('.').map_or(target, |(name, _)| name)
                };
                if rules.alias.is_empty() {
                    rules.alias = tl_sql::private_name("__target", program, &[]);
                }
                let (inputs, normalized) = tl_sql::predicate_inputs(path, expression, &rules.alias)?;
                let mut check = Predicate { target, expression, inputs, normalized, lookup: None };
                if names
                    .tables
                    .get(path)
                    .is_some_and(|table| may_read_sibling(names, table, target, expression))
                {
                    // An extended table shares row IDs across its operations.
                    let table = path.replace('"', "\"\"");
                    let predicate = format!(
                        "_id IN (SELECT _id FROM \"{table}\" AS \"{}\" WHERE ({}\n))",
                        rules.alias,
                        check.sql()
                    );
                    check.lookup = Some(Lookup { table: path.to_owned(), predicate });
                }
                rules.history |= !check.inputs.is_empty() || check.lookup.is_some();
                rules.checks.push(check);
            }
            _ => {}
        }
    }
    Ok(rules)
}

impl Rules<'_> {
    pub fn sources(&self, prior: Option<&SourceMap>) -> Result<tl_store::Predicates> {
        let mut sources = tl_store::Predicates { alias: self.alias.clone(), inputs: Map::new() };
        for p in &self.checks {
            for name in &p.inputs {
                let table = prior.and_then(|m| m.tables.get(name)).ok_or(Error::PlanStale)?;
                let lookup = p.lookup.as_ref().map(|l| l.predicate.as_str());
                for sql in std::iter::once(p.sql()).chain(lookup) {
                    sources.inputs.entry(sql.to_owned()).or_default().insert(name.clone(), table.clone());
                }
            }
            // A target without a stored version was refused if it needed one.
            if let Some(lookup) = &p.lookup
                && let Some(table) = prior.and_then(|m| m.tables.get(&lookup.table))
            {
                sources
                    .inputs
                    .entry(lookup.predicate.clone())
                    .or_default()
                    .insert(lookup.table.clone(), table.clone());
            }
        }
        Ok(sources)
    }

    pub fn bind(
        &self,
        names: &SourceMap,
        prior: Option<&SourceMap>,
        plan: &mut PlanRequest,
    ) -> Result<Set<(NodeId, String)>> {
        let mut lookups = Set::new();
        let mut bound = Map::new();
        for check in &self.checks {
            let &Predicate { target, expression, ref inputs, ref lookup, .. } = check;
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
                let input = stored(prior, name, &mut lookups)?;
                schemas.insert(name.clone(), schema(input));
            }
            let fields =
                tl_sql::predicate_columns(path, expression, &schemas).map_err(|e| e.context(target))?;
            table.collect_origins(&mut plan.origins, fields.iter().map(String::as_str));
            for source in names.target(target).ok_or(Error::PlanStale)? {
                let port = source.port.as_deref().unwrap_or_default();
                // A row-local call over a spread ran once per writer. Its own
                // columns select the same rows there, but a position or row
                // ID of the spread does not name a row of any one writer.
                let writers = names.spreads.get(&source.node);
                if writers.is_some() && fields.iter().any(|name| name == "_pos" || name == "_id") {
                    return Err(invalid(format!(
                        "cannot slice {target} by _pos or _id: it is computed per spread writer; \
                         filter on its columns or REFRESH the whole table (REFRESH {target})"
                    )));
                }
                for call in writers.map_or(std::slice::from_ref(&source.node), Vec::as_slice) {
                    let key = (call, port, expression);
                    if bound.contains_key(&key) {
                        continue;
                    }
                    let mut projection = Map::new();
                    let mut sibling = None;
                    for name in &fields {
                        if let Some(column) = table.columns.get(name)
                            && column.node == source.node
                            && column.port == source.port
                        {
                            projection.insert(name.clone(), column.column.ok_or(Error::PlanStale)?);
                        } else if name == "_id" {
                            projection.insert(name.clone(), row_id(plan, call, port)?);
                        } else if name != "_pos" {
                            sibling = Some(name);
                        }
                    }
                    let Some(name) = sibling else {
                        bound.insert(key, (check.sql(), projection));
                        continue;
                    };
                    if writers.is_some() {
                        return Err(invalid(format!(
                            "cannot slice {target} by {name}: it is computed per spread writer and {name} \
                             is not one of its columns; filter on its columns or REFRESH the whole table \
                             (REFRESH {target})"
                        )));
                    }
                    let lookup = lookup.as_ref().ok_or(Error::PlanStale)?;
                    let input = stored(prior, &lookup.table, &mut lookups)?;
                    if let Some(name) = fields.iter().find(|name| {
                        !input.columns.contains_key(*name) && !SYSTEM_COLUMNS.iter().any(|(s, _)| s == name)
                    }) {
                        return Err(Error::VersionGone(format!(
                            "no stored column {name} in {}",
                            lookup.table
                        )));
                    }
                    let projection = Map::from([("_id".to_owned(), row_id(plan, call, port)?)]);
                    bound.insert(key, (lookup.predicate.as_str(), projection));
                }
            }
        }
        // Keep the field ordinals from schema-only analysis on the assigned
        // rule. A worker need not plan an extra SQL query to discover them.
        for rule in &mut plan.cache {
            let (node, port, raw, undo) = match rule {
                CacheRule::Refresh(n, Some(x)) => (&*n, "", x.as_str(), false),
                CacheRule::Unrefresh(n, Some(x)) => (&*n, "", x.as_str(), true),
                CacheRule::Port { node, port, predicate, undo, .. } => {
                    (&*node, port.as_str(), predicate.as_str(), *undo)
                }
                _ => continue,
            };
            let (predicate, fields) = bound.get(&(node, port, raw)).ok_or(Error::PlanStale)?;
            *rule = CacheRule::Port {
                node: node.clone(),
                port: port.to_owned(),
                predicate: (*predicate).to_owned(),
                fields: fields.clone(),
                undo,
            };
        }
        Ok(lookups)
    }
}

/// Whether the filter names a column that a refreshed operation did not
/// compute. Matching text can only overstate it: binding decides exactly.
fn may_read_sibling(names: &SourceMap, table: &PortRef, target: &str, expression: &str) -> bool {
    let text = expression.to_ascii_lowercase();
    let read: Vec<_> =
        table.columns.iter().filter(|(name, _)| text.contains(&name.to_ascii_lowercase())).collect();
    names.target(target).is_some_and(|mut sources| {
        sources.any(|s| read.iter().any(|(_, column)| column.node != s.node || column.port != s.port))
    })
}

/// The ordinal of `_id` after the declared columns of one output.
fn row_id(plan: &PlanRequest, node: &NodeId, port: &str) -> Result<usize> {
    let output = plan.graph.nodes.get(node).and_then(|op| op.outputs.get(port));
    Ok(output.ok_or(Error::PlanStale)?.len() + 1)
}

/// A table of the starting commit that a filter reads whole.
fn stored<'a>(
    prior: Option<&'a SourceMap>,
    name: &str,
    lookups: &mut Set<(NodeId, String)>,
) -> Result<&'a PortRef> {
    let missing = || Error::VersionGone(format!("no stored starting view for {name}"));
    let archived = prior.ok_or_else(missing)?;
    if archived.unresolved.contains(name) {
        return Err(missing());
    }
    let input =
        archived.tables.get(name).filter(|t| !t.ephemeral && t.temp.is_empty()).ok_or_else(missing)?;
    if !archived.unresolved.is_empty()
        && input.columns.keys().any(|field| archived.unresolved.contains(&format!("{name}.{field}")))
    {
        return Err(missing());
    }
    for reference in archived.target(name).ok_or_else(missing)? {
        lookups.insert((reference.node.clone(), reference.port.clone().unwrap_or_default()));
    }
    Ok(input)
}

fn schema(table: &PortRef) -> Schema {
    let mut fields: Schema = table.schema.iter().filter(|f| !table.temp.contains(&f.name)).cloned().collect();
    fields.extend(SYSTEM_COLUMNS.map(|(name, ty)| Field::new(name, ty)));
    fields
}
