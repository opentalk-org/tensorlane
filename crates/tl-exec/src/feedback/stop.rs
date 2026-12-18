//! Evaluate the compiler's fully parenthesized stop expression. Literal atoms
//! are JSON. References name typed, projected columns by binding ordinal.
use arrow_array::{
    Array, ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
    TimestampMicrosecondArray,
};
use serde_json::Value;
use tl_core::{Map, Result, invalid, runtime};

fn scalar(a: &ArrayRef) -> Result<Value> {
    if a.len() != 1 || a.is_null(0) {
        return Err(invalid("until requires exactly one non-null value per input"));
    }
    macro_rules! typed {
        ($ty:ty) => {
            if let Some(column) = a.as_any().downcast_ref::<$ty>() {
                return Ok(Value::from(column.value(0)));
            }
        };
    }
    typed!(Int64Array);
    typed!(BooleanArray);
    typed!(StringArray);
    typed!(TimestampMicrosecondArray);
    typed!(Float64Array);
    Err(invalid("unsupported until operand"))
}

fn binary(x: Value, op: &str, y: Value) -> Result<Value> {
    use std::cmp::Ordering::*;
    if let (Some(a), Some(b)) = (x.as_bool(), y.as_bool()) {
        match op {
            "&&" => return Ok((a && b).into()),
            "||" => return Ok((a || b).into()),
            _ => {}
        }
    }
    let order = match (&x, &y) {
        (Value::Bool(a), Value::Bool(b)) => a.cmp(b),
        (Value::String(a), Value::String(b)) => a.cmp(b),
        (Value::Number(a), Value::Number(b)) => {
            if let (Some(a), Some(b)) = (a.as_i64(), b.as_i64())
                && op != "/"
            {
                if matches!(op, "+" | "-" | "*") {
                    return match op {
                        "+" => a.checked_add(b),
                        "-" => a.checked_sub(b),
                        _ => a.checked_mul(b),
                    }
                    .map(Value::from)
                    .ok_or_else(|| invalid("until integer overflow"));
                }
                a.cmp(&b)
            } else {
                let (Some(a), Some(b)) = (a.as_f64(), b.as_f64()) else {
                    return Err(invalid("invalid until numbers"));
                };
                if matches!(op, "+" | "-" | "*" | "/") {
                    let result = match op {
                        "+" => a + b,
                        "-" => a - b,
                        "*" => a * b,
                        _ => a / b,
                    };
                    if !result.is_finite() {
                        return Err(invalid("non-finite until expression"));
                    }
                    return Ok(result.into());
                }
                a.partial_cmp(&b).ok_or_else(|| invalid("non-finite until comparison"))?
            }
        }
        _ => return Err(invalid("invalid until operand pair")),
    };
    Ok(Value::Bool(match op {
        "==" => order == Equal,
        "!=" => order != Equal,
        "<" => order == Less,
        "<=" => order != Greater,
        ">" => order == Greater,
        ">=" => order != Less,
        _ => return Err(invalid("invalid until operator")),
    }))
}

fn parse<'a>(s: &'a str, fields: &Map<&str, Value>, depth: usize) -> Result<(Value, &'a str)> {
    if depth > 256 {
        return Err(invalid("until expression too deep"));
    }
    if let Some(start) = s.strip_prefix('(') {
        let (left, next) = parse(start, fields, depth + 1)?;
        let Some((op, rhs)) = next.strip_prefix(' ').and_then(|next| next.split_once(' ')) else {
            return Err(invalid("missing until operator"));
        };
        let (right, rest) = parse(rhs, fields, depth + 1)?;
        return Ok((
            binary(left, op, right)?,
            rest.strip_prefix(')').ok_or_else(|| invalid("unclosed until expression"))?,
        ));
    }
    if s.starts_with('$') {
        let i = s.find([' ', ')']).unwrap_or(s.len());
        let val = fields.get(&s[..i]).ok_or_else(|| invalid("unbound until input"))?;
        return Ok((val.clone(), &s[i..]));
    }
    if !s.starts_with('"') {
        let i = s.find([' ', ')']).unwrap_or(s.len());
        return Ok((serde_json::from_str(&s[..i]).map_err(runtime)?, &s[i..]));
    }
    let mut atoms = serde_json::Deserializer::from_str(s).into_iter::<Value>();
    let value = atoms.next().ok_or_else(|| invalid("expected until operand"))?.map_err(runtime)?;
    Ok((value, &s[atoms.byte_offset()..]))
}

pub(super) fn evaluate<'a>(
    text: Option<&str>,
    fields: impl Iterator<Item = (&'a str, Result<ArrayRef>)>,
) -> Result<Option<RecordBatch>> {
    let Some(text) = text else { return Ok(None) };
    let data = fields.map(|(name, array)| Ok((name, scalar(&array?)?))).collect::<Result<_>>()?;
    let (Value::Bool(done), "") = parse(text, &data, 0)? else {
        return Err(invalid("until must return one boolean"));
    };
    Ok(Some(
        RecordBatch::try_from_iter([(
            "until",
            std::sync::Arc::new(BooleanArray::from(vec![done])) as ArrayRef,
        )])
        .map_err(runtime)?,
    ))
}
