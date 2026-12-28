//! Compile a pipeline view without opening a catalog. SQL names are useful for
//! execution, but its identity uses a separate alpha-renamed syntax tree.
use sqlparser::{
    ast::{
        Distinct, Expr, GroupByExpr, Ident, JoinConstraint, JoinOperator, NamedWindowDefinition,
        NamedWindowExpr, ObjectName, ObjectNamePart, Query, Select, SelectItem,
        SelectItemQualifiedWildcardKind, SetExpr, TableAlias, TableFactor, TableWithJoins, UnaryOperator,
        Value, ValueWithSpan, Visit, VisitMut, Visitor, VisitorMut, WindowType,
    },
    parser::{Parser, ParserOptions},
    tokenizer::Token,
};
use std::ops::ControlFlow;
use tl_core::{Error, Map, Result, Set, digest, invalid};
use tl_graph::{Field, OpKind, OpNode, PersistMode, PortRef, Schema, SqlSpec, lineage};

mod canonical;
mod dependencies;
pub use dependencies::{Dependencies, dependencies};
mod joins;
mod literal;
pub(crate) use literal::constant;
mod scope;
use tl_syntax::sql_error;
mod visit;
mod wildcard;

/// Pure type inference for a normalized SELECT over named input schemas.
/// Assembly binds it once. It has no catalog, batch reader or query engine.
pub trait SqlLogicalValidator {
    fn validate(&self, query: &str, inputs: &Map<String, Schema>) -> Result<Schema>;
}

impl<F> SqlLogicalValidator for F
where
    F: Fn(&str, &Map<String, Schema>) -> Result<Schema>,
{
    fn validate(&self, query: &str, inputs: &Map<String, Schema>) -> Result<Schema> {
        self(query, inputs)
    }
}

struct Source<'a> {
    index: usize,
    name: String,
    table: &'a PortRef,
    columns: Vec<String>,
    system: Schema,
    check_temp: bool,
}

#[derive(Default)]
struct Analysis<'a> {
    sources: Vec<Source<'a>>,
    check_temp: bool,
    global: bool,
    complex: bool,
    computed: bool,
    positional: bool,
    volatile: bool,
    scopes: Vec<scope::Scope>,
    ctes: Map<String, (String, Vec<String>)>,
}

/// The tokens of each scalar binding, by its position in the query.
pub(crate) type Constants = Map<usize, Vec<Token>>;

/// Token-level substitution leaves quoted strings and comments alone. Values
/// cannot be parsed as operators, identifiers, or additional SQL statements.
fn parse<'a>(
    src: &str,
    tables: &'a Map<String, PortRef>,
    constants: &Constants,
    analysis: &mut Analysis<'a>,
) -> Result<Box<Query>> {
    let mut position = 0;
    let mut query = tl_syntax::parse_sql(src, |bound, name| {
        let index = position;
        position += 1;
        if let Some(value) = constants.get(&index) {
            bound.extend(value.iter().cloned());
        } else {
            let table = tables.get(&name).ok_or_else(|| invalid(format!("undefined SQL input {name}")))?;
            if analysis.check_temp && table.ephemeral {
                return Err(invalid(format!("temp table {name} in SQL")));
            }
            let index = analysis.sources.len();
            analysis.sources.push(Source {
                index,
                name,
                table,
                columns: Vec::new(),
                system: Vec::new(),
                check_temp: analysis.check_temp,
            });
            bound.push(Token::make_word(&format!("$in{index}"), Some('"')));
        }
        Ok(())
    })?;
    let _ = VisitMut::visit(query.as_mut(), &mut Quote);
    Ok(query)
}

/// The syntax tree is printed for execution and for its identity. The printer
/// takes `''` and `\'` inside a string for quotes that are escaped already, so
/// it can print another string. Escaped here, every string prints exactly.
/// It also joins two minus signs, which start a comment.
struct Quote;

impl VisitorMut for Quote {
    type Break = Error;
    fn pre_visit_value(&mut self, value: &mut ValueWithSpan) -> ControlFlow<Error> {
        if let Value::SingleQuotedString(s) | Value::NationalStringLiteral(s) = &mut value.value
            && s.contains('\'')
        {
            *s = s.replace('\'', "''");
        }
        ControlFlow::Continue(())
    }
    fn post_visit_expr(&mut self, value: &mut Expr) -> ControlFlow<Error> {
        if let Expr::UnaryOp { op: UnaryOperator::Minus, expr } = value
            && expr.to_string().starts_with('-')
        {
            let inner = std::mem::replace(expr.as_mut(), Expr::Value(Value::Null.into()));
            **expr = Expr::Nested(Box::new(inner));
        }
        ControlFlow::Continue(())
    }
}

#[cfg(test)]
pub fn lower(
    src: &str,
    tables: &Map<String, PortRef>,
    constants: &Map<usize, String>,
    validator: &dyn SqlLogicalValidator,
    origins: &mut Set<String>,
) -> Result<OpNode> {
    let typed = |text: &String| {
        let value = serde_json::from_str(text).map_err(sql_error)?;
        literal::constant(&value, &tl_graph::TypeSpec::Str)
    };
    let constants = constants.iter().map(|(i, v)| Ok((*i, typed(v)?))).collect::<Result<_>>()?;
    lower_with(src, tables, &constants, validator, origins, true).map(|(node, _)| node)
}

pub(crate) type UsedSources = Vec<(String, Vec<String>)>;

pub(crate) fn lower_with(
    src: &str,
    tables: &Map<String, PortRef>,
    constants: &Constants,
    validator: &dyn SqlLogicalValidator,
    origins: &mut Set<String>,
    check_temp: bool,
) -> Result<(OpNode, UsedSources)> {
    let mut analysis = Analysis { check_temp, ..Default::default() };
    let mut ast = parse(src, tables, constants, &mut analysis)?;
    let mut query = ast.to_string();
    analysis.bind_query(&mut ast)?;
    let mut code = canonical::canonicalize(&mut ast, &analysis.sources);
    let mut schemas = Map::new();
    let mut inputs = Map::new();
    let mut columns = Vec::new();
    let mut used = Vec::new();
    let mut system_inputs = Set::new();
    let mut provenance = Map::new();
    for (i, source) in analysis.sources.into_iter().enumerate() {
        source.table.collect_origins(origins, source.columns.iter().map(String::as_str));
        let slot = format!("$in{i}");
        let mut fields = source.table.schema.clone();
        if !source.system.is_empty() {
            system_inputs.insert(slot.clone());
            for mut field in source.system {
                match field.name.as_str() {
                    "_id" | "_pos" => (),
                    name => {
                        // Producer job IDs and display names are observations
                        // outside the column hashes. Never reuse them blindly.
                        analysis.volatile = true;
                        *provenance.entry(slot.clone()).or_insert(false) |=
                            matches!(name, "_parent" | "_cursor");
                        if name != "_source" {
                            field.ty = tl_graph::TypeSpec::Nullable(Box::new(field.ty));
                        }
                    }
                }
                fields.push(field);
            }
        }
        schemas.insert(slot.clone(), fields);
        inputs.insert(slot.clone(), source.table.row.clone());
        for (c, name) in source.columns.iter().enumerate() {
            let item = source
                .table
                .columns
                .get(name)
                .ok_or_else(|| invalid(format!("undefined SQL column {name}")))?;
            inputs.insert(format!("{slot}.{c}"), item.clone());
        }
        used.push((source.name, source.columns.clone()));
        columns.push(source.columns);
    }
    let schema = validator.validate(&query, &schemas)?;
    if analysis.positional {
        query = visit::project_aliases(&query, &schemas, &columns)?;
    }
    let mut names = Set::new();
    for field in &schema {
        if !names.insert(&field.name) {
            return Err(invalid(format!("duplicate SQL output column {}", field.name)));
        }
        // Every table has its own, so a stored one could never be read.
        if tl_graph::system_type(&field.name).is_some() {
            return Err(invalid(format!("SQL output column {0} needs another name: {0} AS ...", field.name)));
        }
    }
    let projection = columns.len() == 1
        && !analysis.complex
        && matches!(&*ast.body,SetExpr::Select(s) if s.from.len()==1 && s.top.is_none() && s.having.is_none() && s.qualify.is_none());
    let filtered = projection && matches!(&*ast.body,SetExpr::Select(s) if s.selection.is_some());
    let aligned = projection && !filtered;
    let computed_filter = filtered && analysis.computed;
    let mask = filtered && !analysis.computed;
    code.insert(0, ast.to_string());
    // Older unfiltered projections allocated new row identities.
    let op_hash = digest(
        if aligned {
            "sql-projection"
        } else if computed_filter {
            "sql-computed-filter"
        } else {
            "sql"
        },
        code,
    );
    let node = OpNode {
        id: lineage(&op_hash, &inputs),
        kind: OpKind::Sql(SqlSpec {
            query,
            columns,
            system_inputs,
            provenance,
            mask,
            aligned,
            computed_filter,
            incremental: !analysis.global && !analysis.volatile,
            volatile: analysis.volatile,
        }),
        inputs,
        outputs: Map::from([(String::new(), schema)]),
        actors: vec![],
        persist: PersistMode::Auto,
        hints: Map::new(),
        op_hash,
    };
    Ok((node, used))
}
