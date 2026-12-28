//! A scalar binding as SQL. The text of a literal alone does not say its type.
use super::sql_error;
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::Value;
use sqlparser::{
    dialect::GenericDialect,
    tokenizer::{Token, Tokenizer},
};
use tl_core::{Result, invalid};
use tl_graph::TypeSpec;

pub(crate) fn constant(value: &Value, ty: &TypeSpec) -> Result<Vec<Token>> {
    let number = |text: String| Tokenizer::new(&GenericDialect, &text).tokenize().map_err(sql_error);
    Ok(match (value, ty) {
        (_, TypeSpec::Nullable(inner)) => constant(value, inner)?,
        (Value::Null, _) => vec![Token::make_keyword("NULL")],
        (Value::Bool(b), _) => vec![Token::make_keyword(if *b { "TRUE" } else { "FALSE" })],
        // `7 / 2` divides integers, `7 / 2.0` does not.
        (Value::Number(n), TypeSpec::Float) if n.is_i64() || n.is_u64() => number(format!("{n}.0"))?,
        (Value::Number(n), _) => number(n.to_string())?,
        (Value::String(text), TypeSpec::Bytes | TypeSpec::Blob) => {
            let bytes = STANDARD.decode(text).map_err(|_| invalid("invalid base64 bytes"))?;
            vec![Token::HexStringLiteral(bytes.iter().map(|b| format!("{b:02X}")).collect())]
        }
        (Value::String(text), TypeSpec::Timestamp) => {
            let mut tokens = number("TIMESTAMP(6)".into())?;
            tokens.push(Token::SingleQuotedString(text.clone()));
            tokens
        }
        (Value::String(text), _) => vec![Token::SingleQuotedString(text.clone())],
        _ => return Err(invalid("expected a scalar SQL parameter")),
    })
}
