//! Cheap checks that decide whether a query needs the blob layout trace at
//! all. Only the parsed statement and the bound schemas are inspected.
use super::{InputSchema, types};
use datafusion::{
    arrow::datatypes::{DataType, Field},
    sql::sqlparser::ast::{Expr, Statement, Value, Visit, Visitor},
};
use std::ops::ControlFlow;

/// Trace when blob layouts may mix, or when any blob column may meet a
/// non-blob binary value: SQL would coerce a descriptor and compare its 52
/// bytes with payload bytes, or when a function or operator may read a blob
/// value directly. A query without such values pays nothing.
pub(in crate::blobs) fn needs_trace<'a>(
    statement: &Statement,
    inputs: impl Iterator<Item = &'a InputSchema> + Clone,
) -> bool {
    let blobs = inputs.clone().any(|input| input.fields.iter().any(|f| f.ty.contains_blob()));
    blobs
        && (may_mix(inputs.clone())
            || binary_columns(inputs.clone())
            || statement.visit(&mut Bytes).is_break()
            || super::operands::operates_on_blobs(statement, inputs))
}

// Without both layouts, or an already tagged column, no expression can
// combine blob representations.
fn may_mix<'a>(inputs: impl Iterator<Item = &'a InputSchema>) -> bool {
    let (mut inline, mut files) = (false, false);
    for input in inputs {
        for (i, field) in input.fields.iter().enumerate() {
            if !field.ty.contains_blob() {
                continue;
            }
            let mut ty = input.physical.as_ref().and_then(|s| s.fields.get(i)).map(|f| f.data_type());
            while let Some(DataType::List(item)) = ty {
                ty = Some(item.data_type());
            }
            match ty {
                Some(DataType::Binary) => inline = true,
                Some(DataType::Struct(_)) => return true,
                _ => files = true,
            }
            if inline && files {
                return true;
            }
        }
    }
    false
}

// Any binary leaf that is not a blob, including record children, list items
// and opaque values. Blob leaves carry the Blob tag in the bound layout.
fn binary_columns<'a>(inputs: impl Iterator<Item = &'a InputSchema>) -> bool {
    fn binary(field: &Field) -> bool {
        match field.data_type() {
            DataType::List(item) | DataType::LargeList(item) | DataType::FixedSizeList(item, _) => {
                binary(item)
            }
            DataType::Struct(fields) => fields.iter().any(|f| binary(f)),
            DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
            | DataType::FixedSizeBinary(_) => {
                field.metadata().get("tensorlane.type").is_none_or(|tag| tag != r#""Blob""#)
            }
            _ => false,
        }
    }
    inputs
        .into_iter()
        .any(|input| types::bound(input).map_or(true, |bound| bound.fields().iter().any(|f| binary(f))))
}

// Syntax that can produce binary values from non-binary inputs: byte and hex
// literals, casts and typed strings, and every function not known to return
// a non-binary type or the type of its arguments.
struct Bytes;

const SAFE_FUNCTIONS: &[&str] = &[
    "abs",
    "array_agg",
    "array_length",
    "avg",
    "cardinality",
    "ceil",
    "char_length",
    "character_length",
    "coalesce",
    "concat",
    "concat_ws",
    "count",
    "cume_dist",
    "current_date",
    "current_timestamp",
    "date_part",
    "date_trunc",
    "dense_rank",
    "ends_with",
    "exp",
    "extract",
    "first_value",
    "floor",
    "greatest",
    "ifnull",
    "lag",
    "last_value",
    "lead",
    "least",
    "left",
    "length",
    "ln",
    "log",
    "lower",
    "lpad",
    "ltrim",
    "make_array",
    "max",
    "md5",
    "mean",
    "median",
    "min",
    "now",
    "nth_value",
    "ntile",
    "nullif",
    "nvl",
    "octet_length",
    "percent_rank",
    "power",
    "random",
    "rank",
    "regexp_like",
    "regexp_replace",
    "replace",
    "right",
    "round",
    "row_number",
    "rpad",
    "rtrim",
    "sqrt",
    "starts_with",
    "strpos",
    "substr",
    "substring",
    "sum",
    "to_hex",
    "to_timestamp",
    "trim",
    "upper",
];

impl Visitor for Bytes {
    type Break = ();
    fn pre_visit_expr(&mut self, expr: &Expr) -> ControlFlow<()> {
        let binary = match expr {
            Expr::Value(v) => matches!(
                v.value,
                Value::HexStringLiteral(_)
                    | Value::SingleQuotedByteStringLiteral(_)
                    | Value::DoubleQuotedByteStringLiteral(_)
                    | Value::TripleSingleQuotedByteStringLiteral(_)
                    | Value::TripleDoubleQuotedByteStringLiteral(_)
            ),
            Expr::Cast { .. } | Expr::Convert { .. } | Expr::TypedString(_) => true,
            Expr::Function(f) => f
                .name
                .0
                .last()
                .and_then(|p| p.as_ident())
                .is_none_or(|id| !SAFE_FUNCTIONS.iter().any(|safe| id.value.eq_ignore_ascii_case(safe))),
            _ => false,
        };
        if binary { ControlFlow::Break(()) } else { ControlFlow::Continue(()) }
    }
}
