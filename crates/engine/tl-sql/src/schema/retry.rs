//! Which failed work a retry condition selects. It reads only the failures and
//! the projected inputs of the archived run.
use super::{FUNCTIONS, sql_error, types};
use arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch, StringArray};
use datafusion::{
    arrow::{
        compute::cast,
        datatypes::{DataType as Arrow, SchemaRef},
    },
    common::{DFSchema, tree_node::TreeNode},
    logical_expr::{Expr, Volatility},
    physical_expr::PhysicalExpr,
};
use std::sync::Arc;
use tl_core::{Error, Map, Result, Set, invalid, runtime};
use tl_graph::{Field, Schema, SlotKey, TypeSpec};

/// None selects the entire run. A predicate that reads more than `job` returns
/// the row IDs of the matching failures by operation.
pub fn check_retry_filter<'a>(
    expression: &str,
    job: &str,
    failures: impl Iterator<Item = (&'a str, &'a str, Option<&'a str>)>,
) -> Result<Option<Map<String, Set<String>>>> {
    let mut failures = failures.map(|(op, message, uid)| (Some(op), Some(message), uid)).collect::<Vec<_>>();
    if failures.is_empty() {
        failures.push((None, None, None));
    }
    let mut columns = vec![
        ("job", StringArray::from(vec![job; failures.len()])),
        ("op", StringArray::from_iter(failures.iter().map(|f| f.0))),
        ("message", StringArray::from_iter(failures.iter().map(|f| f.1))),
    ];
    if failures.iter().any(|f| f.2.is_some()) {
        columns.push(("_id", StringArray::from_iter(failures.iter().map(|f| f.2))));
    }
    let batch = RecordBatch::try_from_iter(
        columns.into_iter().map(|(name, values)| (name, Arc::new(values) as ArrayRef)),
    )
    .map_err(|e| invalid(e.to_string()))?;
    let (predicate, needs_failure) = retry_condition(expression, batch.schema())?;
    let values = evaluate(predicate.as_ref(), &batch)?;
    let mut selected = Map::<String, Set<String>>::new();
    for ((id, _, uid), ok) in failures.into_iter().zip(values) {
        if ok {
            if !needs_failure {
                return Ok(None);
            }
            if let Some(id) = id {
                selected.entry(id.to_owned()).or_default().extend(uid.map(str::to_owned));
            }
        }
    }
    if selected.is_empty() {
        return Err(invalid("retry filter excludes all failed work"));
    }
    Ok(Some(selected))
}

fn retry_condition(expression: &str, fields: SchemaRef) -> Result<(Arc<dyn PhysicalExpr>, bool)> {
    let schema = DFSchema::try_from(fields.clone()).map_err(sql_error)?;
    let state = FUNCTIONS.as_ref().map_err(Clone::clone)?;
    let expression = tl_syntax::regrouped_condition(expression)?;
    let condition = state.create_logical_expr(&expression, &schema).map_err(sql_error)?;
    if !immutable(&condition)? || matches!(condition, Expr::Alias(_)) {
        return Err(invalid("expected a deterministic retry condition"));
    }
    let needs_failure = condition.column_refs().iter().any(|c| c.name != "job");
    let predicate = state.create_physical_expr(condition, &schema).map_err(sql_error)?;
    if predicate.data_type(&fields).map_err(sql_error)? != Arrow::Boolean {
        return Err(invalid("expected a Boolean retry condition"));
    }
    Ok((predicate, needs_failure))
}

/// A retry selects the same work whenever it is evaluated. A stable function
/// such as `now()` is fixed within one query only.
fn immutable(condition: &Expr) -> Result<bool> {
    let changes = condition.exists(|e| {
        Ok(match e {
            Expr::ScalarFunction(f) => f.func.signature().volatility != Volatility::Immutable,
            Expr::HigherOrderFunction(f) => f.func.signature().volatility != Volatility::Immutable,
            _ => false,
        })
    });
    changes.map(|changes| !changes).map_err(sql_error)
}

fn evaluate(predicate: &dyn PhysicalExpr, batch: &RecordBatch) -> Result<Vec<bool>> {
    let values = predicate.evaluate(batch).and_then(|v| v.into_array(batch.num_rows())).map_err(sql_error)?;
    let values = values
        .as_any()
        .downcast_ref::<BooleanArray>()
        .ok_or_else(|| invalid("expected a Boolean retry condition"))?;
    Ok(values.iter().map(|value| value == Some(true)).collect())
}

/// A predicate compiled against the archived input projections. No catalog
/// or unassigned columns are available during evaluation.
pub struct RetryPredicate<'a> {
    predicate: Arc<dyn PhysicalExpr>,
    schema: SchemaRef,
    job: &'a str,
    columns: &'a Map<SlotKey, Field>,
    failures: &'a Map<u64, (String, String)>,
}
impl<'a> RetryPredicate<'a> {
    /// `columns` are the projected inputs that the predicate reads. `failures`
    /// maps each failed ordinal to its row ID and message.
    pub fn bind(
        predicate: &str,
        job: &'a str,
        columns: &'a Map<SlotKey, Field>,
        failures: &'a Map<u64, (String, String)>,
    ) -> Result<Self> {
        let mut fields: Schema = columns.values().cloned().collect();
        fields.extend(["job", "op", "message", "_id"].map(|k| Field::new(k, TypeSpec::Str)));
        let schema = types::arrow(&fields)?;
        let (predicate, _) = retry_condition(predicate, schema.clone())?;
        Ok(Self { predicate, schema, job, columns, failures })
    }

    pub fn select(
        &self,
        op: &str,
        positions: &[u64],
        names: &[String],
        pages: &[RecordBatch],
    ) -> Result<Vec<bool>> {
        let mut columns = Vec::with_capacity(self.columns.len() + 4);
        for (i, name) in self.columns.keys().enumerate() {
            let slot = names.binary_search(name).map_err(|_| Error::PlanStale)?;
            let page = pages.get(slot).filter(|p| p.num_columns() == 1).ok_or(Error::PlanStale)?;
            let data = page.column(0);
            let ty = self.schema.field(i).data_type();
            let value = if data.data_type() == ty {
                data.clone()
            } else if matches!((data.data_type(), ty), (Arrow::Timestamp(a,_),Arrow::Timestamp(b,None)) if a==b)
            {
                cast(data, ty).map_err(runtime)?
            } else {
                return Err(Error::PlanStale);
            };
            columns.push(value);
        }
        let errors = positions
            .iter()
            .map(|i| self.failures.get(i).ok_or(Error::PlanStale))
            .collect::<Result<Vec<_>>>()?;
        columns.push(Arc::new(StringArray::from(vec![self.job; positions.len()])));
        columns.push(Arc::new(StringArray::from(vec![op; positions.len()])));
        columns.push(Arc::new(StringArray::from_iter_values(errors.iter().map(|(_, m)| m))));
        columns.push(Arc::new(StringArray::from_iter_values(errors.iter().map(|(id, _)| id))));
        let batch = RecordBatch::try_new(self.schema.clone(), columns).map_err(runtime)?;
        evaluate(self.predicate.as_ref(), &batch)
    }
}
