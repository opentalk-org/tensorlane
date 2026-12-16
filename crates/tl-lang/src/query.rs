//! Compile a pipeline view without opening a catalog. SQL names are useful for
//! execution, but its identity uses a separate alpha-renamed syntax tree.
use crate::SqlLogicalValidator;
use sqlparser::{
    ast::{
        BinaryOperator, Expr, GroupByExpr, Ident, JoinConstraint, JoinOperator, NamedWindowDefinition,
        NamedWindowExpr, ObjectName, ObjectNamePart, Query, Select, SelectItem,
        SelectItemQualifiedWildcardKind, SetExpr, Statement, TableAlias, TableFactor, TableWithJoins, Value,
        Visit, VisitMut, Visitor, VisitorMut, WindowType,
    },
    dialect::GenericDialect,
    parser::Parser,
    tokenizer::{Token, Tokenizer},
};
use std::ops::ControlFlow;
use tl_core::{Error, Map, Result, Set, digest, invalid};
use tl_graph::{Field, OpKind, OpNode, PersistMode, PortRef, Schema, SqlSpec, TypeSpec, lineage};

mod dependencies;
pub(crate) use dependencies::dependencies;
mod scope;
mod visit;

struct Source<'a> {
    table: &'a PortRef,
    columns: Vec<String>,
    system: Schema,
}

#[derive(Default)]
struct Analysis<'a> {
    sources: Vec<Source<'a>>,
    global: bool,
    complex: bool,
    projects_literal: bool,
    scopes: Vec<scope::Scope>,
    ctes: Map<String, (String, Schema)>,
}

fn syntax(e: impl std::fmt::Display) -> Error {
    invalid(format!("SQL: {e}"))
}

fn interpolate(src: &str, mut bind: impl FnMut(&mut Vec<Token>, String) -> Result<()>) -> Result<Vec<Token>> {
    let dialect = GenericDialect;
    let mut tokens = Tokenizer::new(&dialect, src).tokenize().map_err(syntax)?.into_iter();
    let mut bound = Vec::new();
    while let Some(token) = tokens.next() {
        if let Token::Placeholder(ref p) = token {
            if p != "$" || tokens.next() != Some(Token::LBrace) {
                return Err(invalid("expected a ${name} SQL parameter"));
            }
            let mut body = Vec::new();
            loop {
                match tokens.next() {
                    Some(Token::Whitespace(_)) => continue,
                    Some(Token::RBrace) => break,
                    Some(t) => body.push(t),
                    None => return Err(invalid("unclosed SQL interpolation")),
                }
            }
            match body.as_slice() {
                [Token::Word(w)] if w.quote_style == Some('"') => {
                    let text: String = serde_json::from_str(&format!("\"{}\"", w.value)).map_err(syntax)?;
                    bound.push(Token::SingleQuotedString(text))
                }
                [Token::Word(w)] if matches!(w.value.as_str(), "true" | "false" | "none") => {
                    bound.push(Token::make_keyword(match w.value.as_str() {
                        "true" => "TRUE",
                        "false" => "FALSE",
                        _ => "NULL",
                    }));
                }
                [Token::Number(..), ..] | [Token::Minus, Token::Number(..), ..] => {
                    let raw: String = body.iter().map(ToString::to_string).collect();
                    let n = crate::syntax::canonical_number(&raw)
                        .ok_or_else(|| invalid("invalid numeric SQL literal"))?;
                    bound.extend(Tokenizer::new(&dialect, &n).tokenize().map_err(syntax)?)
                }
                _ => {
                    if body.len().is_multiple_of(2) {
                        return Err(invalid("invalid SQL interpolation"));
                    }
                    let mut name = String::new();
                    for (i, t) in body.iter().enumerate() {
                        match t {
                            Token::Word(w) if i % 2 == 0 && w.quote_style.is_none() => {
                                name.push_str(&w.value)
                            }
                            Token::Period if i % 2 == 1 => name.push('.'),
                            _ => return Err(invalid("invalid SQL interpolation")),
                        }
                    }
                    bind(&mut bound, name)?;
                }
            }
        } else {
            bound.push(token);
        }
    }
    Ok(bound)
}

/// Resolve prospective table and constant dependencies before lowering.
pub fn references(src: &str) -> Result<Vec<String>> {
    let mut names = Vec::new();
    interpolate(src, |_, name| {
        names.push(name);
        Ok(())
    })?;
    Ok(names)
}

/// Token-level substitution leaves quoted strings and comments alone. Values
/// cannot be parsed as operators, identifiers, or additional SQL statements.
fn parse<'a>(
    src: &str,
    tables: &'a Map<String, PortRef>,
    constants: &Map<String, String>,
    analysis: &mut Analysis<'a>,
) -> Result<Box<Query>> {
    let dialect = GenericDialect;
    let bound = interpolate(src, |bound, name| {
        if let Some(value) = constants.get(&name) {
            use serde_json::Value as Json;
            let literal = serde_json::from_str::<Json>(value).map_err(syntax)?;
            match literal {
                Json::String(s) => bound.push(Token::SingleQuotedString(s)),
                Json::Null => bound.push(Token::make_keyword("NULL")),
                Json::Bool(b) => bound.push(Token::make_keyword(if b { "TRUE" } else { "FALSE" })),
                Json::Number(n) => {
                    bound.extend(Tokenizer::new(&dialect, &n.to_string()).tokenize().map_err(syntax)?)
                }
                _ => return Err(invalid(format!("expected a scalar SQL parameter: {name}"))),
            }
        } else {
            let table = tables.get(&name).ok_or_else(|| invalid(format!("undefined SQL input {name}")))?;
            if table.ephemeral {
                return Err(invalid(format!("temp table {name} in SQL")));
            }
            let index = analysis.sources.len();
            analysis.sources.push(Source { table, columns: Vec::new(), system: Vec::new() });
            bound.push(Token::make_word(&format!("$in{index}"), Some('"')));
        }
        Ok(())
    })?;
    statement(bound)
}

fn statement(bound: Vec<Token>) -> Result<Box<Query>> {
    let mut statements =
        Parser::new(&GenericDialect).with_tokens(bound).parse_statements().map_err(syntax)?;
    if statements.len() == 1
        && let Some(Statement::Query(q)) = statements.pop()
    {
        return Ok(q);
    }
    Err(invalid("a SQL view requires a single SELECT"))
}

#[derive(Clone, Copy, Default)]
pub enum Validation<'a> {
    /// Resolve direct references and literals only.
    #[default]
    Simple,
    Logical(&'a dyn SqlLogicalValidator),
    /// Infer provisional types for editor queries.
    Preview,
}
pub fn lower(
    src: &str,
    tables: &Map<String, PortRef>,
    constants: &Map<String, String>,
    validation: Validation<'_>,
) -> Result<OpNode> {
    let mut analysis = Analysis::default();
    let mut ast = parse(src, tables, constants, &mut analysis)?;
    let query = ast.to_string();
    let mut schema = analysis.analyze(&mut ast)?;
    let mut schemas = Map::new();
    let mut inputs = Map::new();
    let mut columns = Vec::new();
    for (i, source) in analysis.sources.into_iter().enumerate() {
        let slot = format!("$in{i}");
        let mut fields = source.table.schema.clone();
        fields.extend(source.system);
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
        columns.push(source.columns);
    }
    match validation {
        Validation::Logical(validator) => schema = validator.validate(&query, &schemas)?,
        Validation::Simple if analysis.complex => {
            return Err(Error::Schema("complex SQL requires a logical validator".into()));
        }
        _ => (),
    }
    let mut names = Set::new();
    for field in &schema {
        if !names.insert(&field.name) {
            return Err(invalid(format!("duplicate SQL output column {}", field.name)));
        }
    }
    let mask = !analysis.complex
        && !analysis.projects_literal
        && matches!(&*ast.body, SetExpr::Select(s) if s.selection.is_some());
    let op_hash = digest("sql", [ast.to_string()]);
    Ok(OpNode {
        id: lineage(&op_hash, &inputs),
        kind: OpKind::Sql(SqlSpec { query, columns, mask, incremental: !analysis.global }),
        inputs,
        outputs: Map::from([(String::new(), schema)]),
        actors: vec![],
        persist: PersistMode::Stored,
        hints: Map::new(),
        op_hash,
    })
}
