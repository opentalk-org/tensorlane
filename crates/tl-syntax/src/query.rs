//! Parse SQL templates with Tensorlane literals and splice names.
//! Binding table and column references belongs to the compiler.
use sqlparser::{
    ast::{Query, SetExpr, Statement},
    dialect::GenericDialect,
    parser::Parser,
    tokenizer::{Token, Tokenizer},
};
use tl_core::{Error, Result, invalid};
mod template;
pub use template::tokens as sql_tokens;

pub fn sql_error(e: impl std::fmt::Display) -> Error {
    invalid(format!("SQL: {e}"))
}

fn interpolate(src: &str, mut bind: impl FnMut(&mut Vec<Token>, String) -> Result<()>) -> Result<Vec<Token>> {
    let dialect = GenericDialect;
    let mut input = Vec::new();
    sql_tokens(src, &mut input)?;
    let mut tokens = input.into_iter().map(|t| t.token);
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
                [Token::SingleQuotedString(_)] => bound.extend(body),
                [Token::Word(w)] if matches!(w.value.as_str(), "true" | "false" | "none") => {
                    bound.push(Token::make_keyword(match w.value.as_str() {
                        "true" => "TRUE",
                        "false" => "FALSE",
                        _ => "NULL",
                    }));
                }
                [Token::Number(..)] | [Token::Minus, Token::Number(..)] => {
                    let raw: String = body.iter().map(ToString::to_string).collect();
                    let n = crate::canonical_number(&raw)
                        .ok_or_else(|| invalid("invalid numeric SQL literal"))?;
                    bound.extend(Tokenizer::new(&dialect, &n).tokenize().map_err(sql_error)?)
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

/// Return interpolation names in source order without resolving their meanings.
pub fn references(src: &str) -> Result<Vec<String>> {
    let mut names = Vec::new();
    interpolate(src, |_, name| {
        names.push(name);
        Ok(())
    })?;
    Ok(names)
}

fn statement(bound: Vec<Token>) -> Result<Box<Query>> {
    let mut statements =
        Parser::new(&GenericDialect).with_tokens(bound).parse_statements().map_err(sql_error)?;
    if statements.len() == 1
        && let Some(Statement::Query(mut q)) = statements.pop()
        && !matches!(&*q.body, SetExpr::Values(_))
    {
        super::precedence::regroup(&mut q);
        return Ok(q);
    }
    Err(invalid("a SQL view requires a single SELECT"))
}

pub fn parse(src: &str, bind: impl FnMut(&mut Vec<Token>, String) -> Result<()>) -> Result<Box<Query>> {
    statement(interpolate(src, bind)?)
}

/// Replace references with stable positional names for syntax checks and dependency analysis.
pub fn unbound(src: &str) -> Result<(Box<Query>, Vec<String>)> {
    let mut names = Vec::new();
    let stmt = parse(src, |bound, name| {
        bound.push(Token::make_word(&format!("$arg{}", names.len()), Some('"')));
        names.push(name);
        Ok(())
    })?;
    Ok((stmt, names))
}
