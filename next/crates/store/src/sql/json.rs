//! JSON functions without `datafusion-functions-json` (spec 5.61). Values are Utf8 JSON text,
//! parsed with `serde_json` per row; `->` and `->>` plan to `json_get_json` / `json_as_text`.

use std::sync::Arc;

use arrow::array::{
    Array, ArrayRef, AsArray, BooleanArray, Float64Array, Int64Array, StringArray, UInt64Array,
};
use arrow::datatypes::DataType;
use datafusion::common::{DFSchema, Result, exec_err};
use datafusion::execution::FunctionRegistry;
use datafusion::execution::session_state::SessionState;
use datafusion::logical_expr::planner::{ExprPlanner, PlannerResult, RawBinaryExpr};
use datafusion::logical_expr::{
    ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::sql::sqlparser::ast::BinaryOperator;
use datafusion::sql::sqlparser::dialect::{Dialect, GenericDialect};
use datafusion::sql::sqlparser::parser::{Parser, ParserError};
use datafusion::sql::sqlparser::tokenizer::Token;

const FUNCTIONS: [(&str, JsonOut); 9] = [
    ("json_get", JsonOut::Json),
    ("json_get_json", JsonOut::Json),
    ("json_as_text", JsonOut::Text),
    ("json_get_str", JsonOut::Str),
    ("json_get_int", JsonOut::Int),
    ("json_get_float", JsonOut::Float),
    ("json_get_bool", JsonOut::Bool),
    ("json_contains", JsonOut::Contains),
    ("json_length", JsonOut::Length),
];

/// Registers the nine UDFs and `JsonPlanner` on the state `engine::session` builds.
pub(crate) fn register(state: &mut SessionState) -> Result<()> {
    for (name, out) in FUNCTIONS {
        let f = JsonGet {
            name,
            out,
            signature: Signature::variadic_any(Volatility::Immutable),
        };
        state.register_udf(Arc::new(ScalarUDF::new_from_impl(f)))?;
    }
    state.register_expr_planner(Arc::new(JsonPlanner))?;
    Ok(())
}

/// One implementation, nine names: the JSON text, then zero or more path keys (Utf8 key or
/// Int64 index). Anything missing or mistyped gives NULL.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct JsonGet {
    name: &'static str,
    out: JsonOut,
    signature: Signature,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum JsonOut {
    Json,
    Text,
    Str,
    Int,
    Float,
    Bool,
    Contains,
    Length,
}

impl ScalarUDFImpl for JsonGet {
    fn name(&self) -> &str {
        self.name
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
        Ok(match self.out {
            JsonOut::Json | JsonOut::Text | JsonOut::Str => DataType::Utf8,
            JsonOut::Int => DataType::Int64,
            JsonOut::Float => DataType::Float64,
            JsonOut::Bool | JsonOut::Contains => DataType::Boolean,
            JsonOut::Length => DataType::UInt64,
        })
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let n = args.number_rows;
        let Some(first) = args.args.first() else {
            return exec_err!("{} needs a JSON argument", self.name);
        };
        let text = arrow::compute::cast(&first.to_array(n)?, &DataType::Utf8)?;
        let text = text.as_string::<i32>();
        let keys: Vec<ArrayRef> = args.args[1..]
            .iter()
            .map(|a| a.to_array(n))
            .collect::<Result<_>>()?;
        for k in &keys {
            if !matches!(
                k.data_type(),
                DataType::Utf8
                    | DataType::LargeUtf8
                    | DataType::Utf8View
                    | DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::Int64
                    | DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
                    | DataType::UInt64
                    | DataType::Null
            ) {
                return exec_err!(
                    "{}: a path key must be a string or an integer, not {}",
                    self.name,
                    k.data_type()
                );
            }
        }
        let mut values: Vec<Option<serde_json::Value>> = Vec::with_capacity(n);
        let mut valid = Vec::with_capacity(n);
        for row in 0..n {
            let parsed = (!text.is_null(row))
                .then(|| serde_json::from_str::<serde_json::Value>(text.value(row)).ok())
                .flatten();
            valid.push(parsed.is_some());
            let hit = match (&parsed, keys_of(&keys, row)) {
                (Some(v), Some(path)) => walk(v, &path).cloned(),
                _ => None,
            };
            values.push(hit);
        }
        let out: ArrayRef = match self.out {
            JsonOut::Json => Arc::new(StringArray::from_iter(
                values.iter().map(|v| v.as_ref().map(|v| v.to_string())),
            )),
            JsonOut::Text => Arc::new(StringArray::from_iter(values.iter().map(|v| {
                v.as_ref().map(|v| match v {
                    serde_json::Value::String(s) => s.clone(),
                    other => other.to_string(),
                })
            }))),
            JsonOut::Str => {
                Arc::new(StringArray::from_iter(values.iter().map(|v| {
                    v.as_ref().and_then(|v| v.as_str().map(str::to_string))
                })))
            }
            JsonOut::Int => Arc::new(Int64Array::from_iter(
                values.iter().map(|v| v.as_ref().and_then(|v| v.as_i64())),
            )),
            JsonOut::Float => Arc::new(Float64Array::from_iter(
                values.iter().map(|v| v.as_ref().and_then(|v| v.as_f64())),
            )),
            JsonOut::Bool => Arc::new(BooleanArray::from_iter(
                values.iter().map(|v| v.as_ref().and_then(|v| v.as_bool())),
            )),
            JsonOut::Contains => Arc::new(BooleanArray::from_iter(
                values
                    .iter()
                    .zip(&valid)
                    .map(|(v, ok)| ok.then_some(v.is_some())),
            )),
            JsonOut::Length => Arc::new(UInt64Array::from_iter(values.iter().map(|v| match v {
                Some(serde_json::Value::Array(a)) => Some(a.len() as u64),
                Some(serde_json::Value::Object(o)) => Some(o.len() as u64),
                _ => None,
            }))),
        };
        Ok(ColumnarValue::Array(out))
    }
}

enum PathKey {
    Key(String),
    /// Negative counts from the end.
    Index(i64),
}

fn walk<'a>(v: &'a serde_json::Value, path: &[PathKey]) -> Option<&'a serde_json::Value> {
    let mut v = v;
    for k in path {
        v = match (k, v) {
            (PathKey::Key(k), serde_json::Value::Object(o)) => o.get(k)?,
            (PathKey::Index(i), serde_json::Value::Array(a)) => {
                let i = if *i < 0 { a.len() as i64 + i } else { *i };
                a.get(usize::try_from(i).ok()?)?
            }
            _ => return None,
        };
    }
    Some(v)
}

/// The path keys of one row; None when a key is NULL or overflows i64.
fn keys_of(keys: &[ArrayRef], row: usize) -> Option<Vec<PathKey>> {
    use arrow::datatypes::{
        Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
    };
    keys.iter()
        .map(|k| {
            if k.is_null(row) {
                return None;
            }
            match k.data_type() {
                DataType::Int8 => Some(PathKey::Index(i64::from(
                    k.as_primitive::<Int8Type>().value(row),
                ))),
                DataType::Int16 => Some(PathKey::Index(i64::from(
                    k.as_primitive::<Int16Type>().value(row),
                ))),
                DataType::Int32 => Some(PathKey::Index(i64::from(
                    k.as_primitive::<Int32Type>().value(row),
                ))),
                DataType::Int64 => Some(PathKey::Index(k.as_primitive::<Int64Type>().value(row))),
                DataType::UInt8 => Some(PathKey::Index(i64::from(
                    k.as_primitive::<UInt8Type>().value(row),
                ))),
                DataType::UInt16 => Some(PathKey::Index(i64::from(
                    k.as_primitive::<UInt16Type>().value(row),
                ))),
                DataType::UInt32 => Some(PathKey::Index(i64::from(
                    k.as_primitive::<UInt32Type>().value(row),
                ))),
                DataType::UInt64 => i64::try_from(k.as_primitive::<UInt64Type>().value(row))
                    .ok()
                    .map(PathKey::Index),
                DataType::LargeUtf8 => {
                    Some(PathKey::Key(k.as_string::<i64>().value(row).to_string()))
                }
                DataType::Utf8View => Some(PathKey::Key(
                    k.as_string_view().value(row).to_string(),
                )),
                _ => Some(PathKey::Key(k.as_string::<i32>().value(row).to_string())),
            }
        })
        .collect()
}

/// `->` → `json_get_json(left, right)`, `->>` → `json_as_text(left, right)`.
#[derive(Debug)]
pub(crate) struct JsonPlanner;

impl ExprPlanner for JsonPlanner {
    fn plan_binary_op(
        &self,
        expr: RawBinaryExpr,
        _schema: &DFSchema,
    ) -> Result<PlannerResult<RawBinaryExpr>> {
        let out = match expr.op {
            BinaryOperator::Arrow => ("json_get_json", JsonOut::Json),
            BinaryOperator::LongArrow => ("json_as_text", JsonOut::Text),
            _ => return Ok(PlannerResult::Original(expr)),
        };
        let udf = ScalarUDF::new_from_impl(JsonGet {
            name: out.0,
            out: out.1,
            signature: Signature::variadic_any(Volatility::Immutable),
        });
        Ok(PlannerResult::Planned(
            udf.call(vec![expr.left, expr.right]),
        ))
    }
}

/// The dialect of `engine::parse`: `GenericDialect` with `->` and `->>` ranked above
/// comparisons (spec 5.61); every other token keeps Generic's precedence.
#[derive(Debug, Default)]
pub struct FgDialect(GenericDialect);

macro_rules! forward {
    ($($name:ident),* $(,)?) => {
        $(fn $name(&self) -> bool { self.0.$name() })*
    };
}

impl Dialect for FgDialect {
    fn dialect(&self) -> std::any::TypeId {
        std::any::TypeId::of::<GenericDialect>()
    }
    fn is_delimited_identifier_start(&self, ch: char) -> bool {
        self.0.is_delimited_identifier_start(ch)
    }
    fn is_identifier_start(&self, ch: char) -> bool {
        self.0.is_identifier_start(ch)
    }
    fn is_identifier_part(&self, ch: char) -> bool {
        self.0.is_identifier_part(ch)
    }
    fn get_next_precedence(&self, parser: &Parser) -> Option<std::result::Result<u8, ParserError>> {
        match parser.peek_token_ref().token {
            Token::Arrow | Token::LongArrow => Some(Ok(25)),
            _ => None,
        }
    }
    forward!(
        supports_unicode_string_literal,
        supports_partition_by_after_order_by,
        supports_array_join_syntax,
        supports_group_by_expr,
        supports_group_by_with_modifier,
        supports_left_associative_joins_without_parens,
        supports_connect_by,
        supports_match_recognize,
        supports_pipe_operator,
        supports_start_transaction_modifier,
        supports_window_function_null_treatment_arg,
        supports_dictionary_syntax,
        supports_window_clause_named_window_reference,
        supports_parenthesized_set_variables,
        supports_select_wildcard_except,
        support_map_literal_syntax,
        allow_extract_custom,
        allow_extract_single_quotes,
        supports_extract_comma_syntax,
        supports_create_view_comment_syntax,
        supports_parens_around_table_factor,
        supports_values_as_table_factor,
        supports_create_index_with_clause,
        supports_explain_with_utility_options,
        supports_limit_comma,
        supports_update_order_by,
        supports_from_first_select,
        supports_projection_trailing_commas,
        supports_asc_desc_in_column_definition,
        supports_try_convert,
        supports_bitwise_shift_operators,
        supports_comment_on,
        supports_load_extension,
        supports_named_fn_args_with_assignment_operator,
        supports_struct_literal,
        supports_empty_projections,
        supports_nested_comments,
        supports_multiline_comment_hints,
        supports_user_host_grantee,
        supports_string_escape_constant,
        supports_array_typedef_with_brackets,
        supports_match_against,
        supports_set_names,
        supports_comma_separated_set_assignments,
        supports_filter_during_aggregation,
        supports_select_wildcard_exclude,
        supports_data_type_signed_suffix,
        supports_interval_options,
        supports_quote_delimited_string,
        supports_select_wildcard_replace,
        supports_select_wildcard_ilike,
        supports_select_wildcard_rename,
        supports_optimize_table,
        supports_install,
        supports_detach,
        supports_prewhere,
        supports_with_fill,
        supports_limit_by,
        supports_interpolate,
        supports_settings,
        supports_select_format,
        supports_comment_optimizer_hint,
        supports_constraint_keyword_without_name,
        supports_key_column_option,
        supports_comma_separated_trim,
        supports_cte_without_as,
        supports_select_item_multi_column_alias,
        supports_xml_expressions,
    );
}
