//! Preserve the input ordinal of each occurrence across a pipeline filter.
use arrow_array::{Int64Array, RecordBatch};
use datafusion::{
    arrow::datatypes::{DataType, Field, Schema},
    sql::sqlparser::ast::{Expr, Ident, SelectItem, SetExpr, Statement, TableAliasColumnDef, TableFactor},
};
use futures::{Stream, StreamExt};
use std::sync::Arc;
use tl_core::{Result, invalid, runtime};
use tl_graph::{self as graph, TypeSpec};

pub(crate) const POSITION: &str = "__tl_position";

// SQL identifier normalization is disabled. Choose a name outside both the
// user's syntax and the declared inputs, even for a quoted identifier.
pub(super) fn private_name(prefix: &str, query: &str, fields: &[graph::Field]) -> String {
    let mut name = prefix.to_owned();
    while query.contains(&name) || fields.iter().any(|f| f.name == name) {
        name.push_str("_internal");
    }
    name
}

pub(crate) fn project(statement: &mut Statement, name: &str) -> Result<()> {
    let malformed = || invalid("expected a pipeline filter over a single table");
    let Statement::Query(query) = statement else { return Err(malformed()) };
    let SetExpr::Select(select) = query.body.as_mut() else { return Err(malformed()) };
    let [source] = select.from.as_mut_slice() else { return Err(malformed()) };
    let TableFactor::Table { alias, .. } = &mut source.relation else { return Err(malformed()) };
    if let Some(alias) = alias
        && !alias.columns.is_empty()
    {
        alias.columns.push(TableAliasColumnDef::from_name(name));
    }
    for item in &mut select.projection {
        if let SelectItem::Wildcard(options) | SelectItem::QualifiedWildcard(_, options) = item {
            crate::selection::exclude(options, [name.to_owned()]);
        }
    }
    select.projection.push(SelectItem::UnnamedExpr(Expr::Identifier(Ident::new(name))));
    Ok(())
}

pub(crate) fn number<S: Stream<Item = Result<RecordBatch>>>(
    input: &mut crate::InputSchema,
    stream: S,
    name: &str,
    mut next: i64,
) -> impl Stream<Item = Result<RecordBatch>> + use<S> {
    let width = input.fields.len();
    let field = Arc::new(Field::new(name, DataType::Int64, false));
    input.fields.push(graph::Field::new(name, TypeSpec::Int));
    if let Some(schema) = &mut input.physical {
        let mut fields = schema.fields.to_vec();
        fields.push(field.clone());
        *schema = Arc::new(Schema::new_with_metadata(fields, schema.metadata.clone()));
    }
    stream.map(move |batch| {
        let (schema, mut columns, rows) = batch?.into_parts();
        if columns.len() != width {
            return Err(invalid("wrong filter input width"));
        }
        let first = next;
        next = first
            .checked_add(i64::try_from(rows).map_err(runtime)?)
            .ok_or_else(|| invalid("too many SQL input rows"))?;
        let mut fields = schema.fields.to_vec();
        fields.push(field.clone());
        columns.push(Arc::new(Int64Array::from_iter_values(first..next)));
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).map_err(runtime)
    })
}
