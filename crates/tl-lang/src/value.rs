use super::{Compiler, Expr, Field, Item, Result, Schema, TypeSpec, invalid, runtime, split};
use TypeSpec::{Blob, Bool, Bytes, Float, Int, List, Nullable, Str, Timestamp};
use serde_json::{Value, json};
use tl_core::{Map, Set};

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

// Nested arrays inside a shaped tensor describe axes, not nested list cells.
// Validate the declared extents without allocating their product.
fn tensor(value: &Value, dtype: &str, axes: &[String]) -> bool {
    if let Some((axis, rest)) = axes.split_first() {
        return value.as_array().is_some_and(|items| {
            !items.is_empty()
                && axis.parse() == Ok(items.len())
                && items.iter().all(|v| tensor(v, dtype, rest))
        });
    }
    match dtype {
        "bool" => value.is_boolean(),
        "f16" => value.as_f64().is_some_and(|v| v.abs() < 65_520.0),
        "f32" => value.as_f64().is_some_and(|v| (v as f32).is_finite()),
        "f64" => value.is_number(),
        "i8" => value.as_i64().is_some_and(|v| i8::try_from(v).is_ok()),
        "i16" => value.as_i64().is_some_and(|v| i16::try_from(v).is_ok()),
        "i32" => value.as_i64().is_some_and(|v| i32::try_from(v).is_ok()),
        "i64" => value.is_i64(),
        "u8" => value.as_u64().is_some_and(|v| u8::try_from(v).is_ok()),
        "u16" => value.as_u64().is_some_and(|v| u16::try_from(v).is_ok()),
        "u32" => value.as_u64().is_some_and(|v| u32::try_from(v).is_ok()),
        "u64" => value.is_u64(),
        _ => false,
    }
}
// Integers are exact beyond 2^53. Compare the integral part of a finite
// float first, using a wider integer so the i64 endpoints remain distinct
// from out-of-range floats. Only a tie needs the fractional part.
fn numeric_order(a: &Value, b: &Value) -> std::cmp::Ordering {
    fn mixed(integer: i64, real: f64) -> std::cmp::Ordering {
        i128::from(integer).cmp(&(real as i128)).then_with(|| 0.0_f64.partial_cmp(&real.fract()).unwrap())
    }
    match (a.as_i64(), b.as_i64()) {
        (Some(i), Some(j)) => i.cmp(&j),
        (Some(i), None) => mixed(i, b.as_f64().unwrap()),
        (None, Some(j)) => mixed(j, a.as_f64().unwrap()).reverse(),
        (None, None) => a.as_f64().unwrap().partial_cmp(&b.as_f64().unwrap()).unwrap(),
    }
}

fn binary(l: Value, op: &str, r: Value) -> Result<Value> {
    if matches!(op, "==" | "!=" | ">" | ">=" | "<" | "<=") {
        let order = match (&l, &r) {
            (Value::Bool(a), Value::Bool(b)) if matches!(op, "==" | "!=") => a.cmp(b),
            (Value::String(a), Value::String(b)) => a.cmp(b),
            (Value::Number(_), Value::Number(_)) => numeric_order(&l, &r),
            _ => return Err(invalid(format!("invalid operands for {op}"))),
        };
        return Ok(Value::Bool(match op {
            "==" => order.is_eq(),
            "!=" => order.is_ne(),
            ">" => order.is_gt(),
            ">=" => order.is_ge(),
            "<" => order.is_lt(),
            _ => order.is_le(),
        }));
    }
    if let (Some(a), Some(b)) = (l.as_bool(), r.as_bool()) {
        return match op {
            "&&" => Ok(json!(a && b)),
            "||" => Ok(json!(a || b)),
            _ => Err(invalid("invalid boolean operator")),
        };
    }
    if op != "/"
        && let (Some(a), Some(b)) = (l.as_i64(), r.as_i64())
    {
        let result = match op {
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
    let n = match op {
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

impl Compiler<'_> {
    pub fn literal(&self, file: &str, e: &Expr) -> Result<Value> {
        self.fold(file, e, &mut Set::new(), None)
    }

    pub(crate) fn fold(
        &self,
        file: &str,
        e: &Expr,
        origins: &mut Set<String>,
        mut columns: Option<&mut Map<String, Set<String>>>,
    ) -> Result<Value> {
        if let Expr::Literal(v) = e {
            return serde_json::from_str(v).map_err(runtime);
        }
        // Only a record at the root of an inline row creates columns.
        // Lists and embedded records contribute to their enclosing cell.
        #[derive(Clone, Copy)]
        enum Target<'a> {
            Row,
            Cell,
            Column(&'a str),
        }
        let mut mark = |target: Target<'_>, origin| {
            if let (Target::Column(name), Some(fields)) = (target, columns.as_deref_mut()) {
                fields.entry(name.into()).or_default().insert(origin);
            } else {
                origins.insert(origin);
            }
        };
        // References may cross many modules. Keep pending work on the heap,
        // with explicit leave markers to distinguish sharing from recursion.
        enum Step<'a> {
            Eval(&'a str, &'a Expr, Target<'a>),
            Leave(&'a str),
            Apply(&'a str),
            List(usize),
            Record(&'a [(String, Expr)]),
        }
        let mut steps = vec![Step::Eval(file, e, Target::Row)];
        let mut values = Vec::new();
        let mut active = crate::Set::new();
        while let Some(step) = steps.pop() {
            match step {
                Step::Eval(file, expr, target) => match expr {
                    Expr::Literal(v) => values.push(serde_json::from_str(v).map_err(runtime)?),
                    Expr::Ref(n) => {
                        let key = self.idx.resolve(file, n);
                        let Some((symbol, Item::Let(binding))) = self.idx.defs.get_key_value(&key) else {
                            return Err(invalid(format!("unknown constant {n}")));
                        };
                        // Previously lowered arithmetic always has one scalar
                        // result. A single-row list, in contrast, stays a list.
                        if matches!(binding.value, Expr::Binary(..))
                            && let Some(table) = self.map.tables.get(symbol)
                            && let Some(node) = self.graph.nodes.get(&table.row.node)
                            && let crate::OpKind::Input(crate::InputSpec::Inline(rows)) = &node.kind
                        {
                            for origin in &table.origins {
                                mark(target, origin.clone());
                            }
                            values.push(serde_json::from_str(&rows[0][0]).map_err(runtime)?);
                            continue;
                        }
                        if let Some(origin) = crate::compiler::binding_origin(symbol) {
                            mark(target, origin);
                        }
                        if !active.insert(symbol.as_str()) {
                            return Err(invalid(format!("constant cycle at {symbol}")));
                        }
                        steps.push(Step::Leave(symbol));
                        steps.push(Step::Eval(split(symbol).0, &binding.value, target));
                    }
                    Expr::Binary(l, op, r) => {
                        steps.push(Step::Apply(op));
                        steps.push(Step::Eval(file, r, target));
                        steps.push(Step::Eval(file, l, target));
                    }
                    Expr::List(l) => {
                        steps.push(Step::List(l.len()));
                        let cell = if matches!(target, Target::Row) { Target::Cell } else { target };
                        steps.extend(l.iter().rev().map(|item| Step::Eval(file, item, cell)));
                    }
                    Expr::Record(fields) => {
                        steps.push(Step::Record(fields));
                        steps.extend(fields.iter().rev().map(|(field, item)| {
                            let cell =
                                if matches!(target, Target::Row) { Target::Column(field) } else { target };
                            Step::Eval(file, item, cell)
                        }));
                    }
                    _ => return Err(invalid("expected a constant")),
                },
                Step::Leave(symbol) => {
                    active.remove(symbol);
                }
                Step::Apply(op) => {
                    let r = values.pop().unwrap();
                    let l = values.pop().unwrap();
                    values.push(binary(l, op, r)?);
                }
                Step::List(len) => {
                    let items = values.split_off(values.len() - len);
                    values.push(Value::Array(items));
                }
                Step::Record(fields) => {
                    let names = fields.iter().map(|(name, _)| name.clone());
                    let items = values.drain(values.len() - fields.len()..);
                    let record = names.zip(items).collect();
                    values.push(Value::Object(record));
                }
            }
        }
        Ok(values.pop().unwrap())
    }
    pub(crate) fn validate_cell(value: &mut Value, ty: &TypeSpec) -> bool {
        match (ty, value) {
            (Nullable(_), Value::Null) => true,
            (Nullable(inner), v) => Self::validate_cell(v, inner),
            (List(inner), Value::Array(values)) => values.iter_mut().all(|v| Self::validate_cell(v, inner)),
            (TypeSpec::Tensor(shape), v) if shape.len() > 1 => tensor(v, &shape[0], &shape[1..]),
            (TypeSpec::Record(_, schema), Value::Object(fields)) => {
                for f in schema {
                    if !Self::validate_cell(fields.entry(f.name.clone()).or_insert(Value::Null), &f.ty) {
                        return false;
                    }
                }
                fields.len() == schema.len()
            }
            (t, v) => check(v, t),
        }
    }

    pub fn inline(
        &self,
        file: &str,
        items: &[Expr],
        annotation: Option<Schema>,
        origins: &mut Set<String>,
        columns: &mut Map<String, Set<String>>,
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
            let mut v = self.fold(file, item, origins, Some(columns))?;
            if let Some(fields) = v.as_object()
                && let Some(name) = fields.keys().find(|name| !schema.iter().any(|f| f.name == **name))
            {
                return Err(invalid(format!("extra row field {name}")));
            }
            for f in &schema {
                let x = if let Value::Object(fields) = &mut v {
                    fields.entry(f.name.clone()).or_insert(Value::Null)
                } else if schema.len() == 1 {
                    &mut v
                } else {
                    return Err(invalid("expected a record for a multi-field row"));
                };
                if !Self::validate_cell(x, &f.ty) {
                    return Err(invalid(format!("expected matching type for {}", f.name)));
                }
                row.push(x.to_string());
            }
            rows.push(row);
        }
        Ok((schema, rows))
    }
}

// Different writers can supply the wider element and the nullable
// wrapper. Choosing either writer's complete type loses one of them.
fn common_type(a: &TypeSpec, b: &TypeSpec) -> Option<TypeSpec> {
    match (a, b) {
        _ if a == b => Some(a.clone()),
        (Nullable(_), _) | (_, Nullable(_)) => {
            common_type(a.non_nullable(), b.non_nullable()).map(|t| Nullable(Box::new(t)))
        }
        (List(x), List(y)) => common_type(x, y).map(|t| List(Box::new(t))),
        _ if a.accepts(b) => Some(a.clone()),
        _ if b.accepts(a) => Some(b.clone()),
        _ => None,
    }
}

pub fn reconcile(left: &mut Schema, right: &Schema, marked: &Set<&str>) -> Result<()> {
    let required = |field: &Field| !matches!(field.ty, Nullable(_)) && !marked.contains(field.name.as_str());
    for f in left.iter_mut() {
        if let Some(other) = right.iter().find(|r| r.name == f.name) {
            f.ty = common_type(&f.ty, &other.ty)
                .ok_or_else(|| invalid(format!("incompatible union column {}", f.name)))?;
        } else if required(f) {
            return Err(invalid(format!("missing union column {}", f.name)));
        }
    }
    for f in right {
        if !left.iter().any(|l| l.name == f.name) {
            if required(f) {
                return Err(invalid(format!("missing union column {}", f.name)));
            }
            left.push(f.clone());
        }
    }
    Ok(())
}
