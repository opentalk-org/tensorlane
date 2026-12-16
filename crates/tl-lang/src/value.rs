use super::{Compiler, Expr, Field, Item, Result, Schema, TypeSpec, invalid, runtime, split};
use TypeSpec::{Blob, Bool, Bytes, Float, Int, List, Nullable, Str, Timestamp};
use serde_json::{Value, json};

pub fn infer(x: &Value) -> Result<TypeSpec> {
    Ok(match x {
        Value::Bool(_) => Bool,
        Value::String(_) => Str,
        Value::Number(n) if n.is_i64() => Int,
        Value::Number(_) => Float,
        Value::Array(a) if !a.is_empty() => {
            let first = infer(&a[0])?;
            if matches!(first, List(_)) || a.iter().any(|v| infer(v).as_ref() != Ok(&first)) {
                return Err(invalid("invalid list element type"));
            }
            List(Box::new(first))
        }
        _ => return Err(invalid("cannot infer type of literal")),
    })
}

pub fn check(v: &Value, t: &TypeSpec) -> bool {
    match (t, v) {
        (Nullable(_), Value::Null) => true,
        (Nullable(t), _) => check(v, t),
        (List(t), Value::Array(a)) => a.iter().all(|e| check(e, t)),
        (Timestamp | Blob | Bytes, Value::String(_)) => true,
        _ => infer(v).is_ok_and(|src| t.accepts(&src)),
    }
}
impl Compiler<'_> {
    pub fn literal(&self, file: &str, e: &Expr) -> Result<Value> {
        self.eval(file, e, 0)
    }
    fn eval(&self, file: &str, e: &Expr, depth: usize) -> Result<Value> {
        if depth > 64 {
            return Err(invalid("constant cycle"));
        }
        let sub = |v: &Expr| self.eval(file, v, depth + 1);
        match e {
            Expr::Literal(v) => serde_json::from_str(v).map_err(runtime),
            Expr::Ref(n) => {
                let k = self.idx.resolve(file, n);
                if let Some(Item::Let(b)) = self.idx.defs.get(&k) {
                    self.eval(split(&k).0, &b.value, depth + 1)
                } else {
                    Err(invalid(format!("unknown constant {n}")))
                }
            }
            Expr::List(l) => l.iter().map(sub).collect(),
            Expr::Record(r) => r.iter().map(|(n, v)| Ok((n.clone(), sub(v)?))).collect(),
            Expr::Binary(l, op, r) => {
                let (l, r) = (sub(l)?, sub(r)?);
                if matches!(op.as_str(), "==" | "!=") {
                    return Ok(json!((l == r) == (op == "==")));
                }
                if let (Some(a), Some(b)) = (l.as_bool(), r.as_bool()) {
                    return match op.as_str() {
                        "&&" => Ok(json!(a && b)),
                        "||" => Ok(json!(a || b)),
                        _ => Err(invalid("invalid boolean operator")),
                    };
                }
                // Float conversion would merge adjacent i64 values above 2^53
                // and silently saturate at the ends of the signed range.
                if op != "/"
                    && let (Some(a), Some(b)) = (l.as_i64(), r.as_i64())
                {
                    let result = match op.as_str() {
                        ">" => return Ok(json!(a > b)),
                        ">=" => return Ok(json!(a >= b)),
                        "<" => return Ok(json!(a < b)),
                        "<=" => return Ok(json!(a <= b)),
                        "+" => a.checked_add(b),
                        "-" => a.checked_sub(b),
                        "*" => a.checked_mul(b),
                        _ => return Err(invalid("invalid integer operator")),
                    };
                    return result.map(Value::from).ok_or_else(|| invalid("integer overflow"));
                }
                let (Some(a), Some(b)) = (l.as_f64(), r.as_f64()) else {
                    return Err(invalid("number required"));
                };
                let n = match op.as_str() {
                    ">" => return Ok(json!(a > b)),
                    ">=" => return Ok(json!(a >= b)),
                    "<" => return Ok(json!(a < b)),
                    "<=" => return Ok(json!(a <= b)),
                    "+" => a + b,
                    "-" => a - b,
                    "*" => a * b,
                    "/" if b != 0. => a / b,
                    _ => return Err(invalid("invalid arithmetic")),
                };
                if !n.is_finite() {
                    return Err(invalid("numeric overflow"));
                }
                Ok(json!(n))
            }
            _ => Err(invalid("expected a constant")),
        }
    }
    pub fn inline(
        &self,
        file: &str,
        items: &[Expr],
        annotation: Option<Schema>,
    ) -> Result<(Schema, Vec<Vec<String>>)> {
        let schema = if let Some(s) = annotation {
            s
        } else {
            match items.first() {
                Some(Expr::Record(fields)) => fields
                    .iter()
                    .map(|(n, v)| Ok(Field::new(n, infer(&self.literal(file, v)?)?)))
                    .collect::<Result<_>>()?,
                Some(e) => vec![Field::new("value", infer(&self.literal(file, e)?)?)],
                None => return Err(invalid("empty table requires a type")),
            }
        };
        let mut rows = vec![];
        for item in items {
            let mut row = vec![];
            let v = self.literal(file, item)?;
            if v.as_object().is_some_and(|r| r.len() > schema.len()) {
                return Err(invalid("extra row field"));
            }
            for f in &schema {
                let x = if schema.len() == 1 && !v.is_object() { &v } else { &v[&f.name] };
                if !check(x, &f.ty) {
                    return Err(invalid(format!("expected matching type for {}", f.name)));
                }
                row.push(x.to_string());
            }
            rows.push(row);
        }
        Ok((schema, rows))
    }
}
pub fn reconcile(left: &mut Schema, right: &Schema) -> Result<()> {
    for f in left.iter_mut() {
        if let Some(other) = right.iter().find(|r| r.name == f.name) {
            if other.ty.accepts(&f.ty) {
                f.ty = other.ty.clone();
            } else if !f.ty.accepts(&other.ty) {
                return Err(invalid(format!("incompatible union column {}", f.name)));
            }
        } else if !matches!(f.ty, Nullable(_)) {
            return Err(invalid(format!("missing union column {}", f.name)));
        }
    }
    for f in right {
        if !left.iter().any(|l| l.name == f.name) {
            if !matches!(f.ty, Nullable(_)) {
                return Err(invalid(format!("missing union column {}", f.name)));
            }
            left.push(f.clone());
        }
    }
    Ok(())
}
