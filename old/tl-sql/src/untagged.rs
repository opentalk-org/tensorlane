//! DataFusion compares the metadata of nested fields as part of a type, but
//! drops it from a list cell that it copies out of a batch, as windows,
//! `DISTINCT ON` and `first_value` do. The types it runs on carry none.
//! The result takes its types from the plan over the tagged tables.
use crate::{
    PreparedQuery,
    schema::{self, Tables, sql_error},
    types,
};
use async_trait::async_trait;
use datafusion::{
    arrow::datatypes::{DataType, Field, FieldRef, Schema, SchemaRef},
    catalog::{Session, TableProvider},
    common::{Result as DfResult, internal_datafusion_err, tree_node::TreeNodeRecursion},
    execution::{SendableRecordBatchStream, SessionState, TaskContext},
    logical_expr::{Expr, LogicalPlan, TableProviderFilterPushDown, TableType},
    physical_plan::{
        ExecutionPlan,
        stream::RecordBatchStreamAdapter,
        streaming::{PartitionStream, StreamingTableExec},
    },
};
use futures::StreamExt;
use std::sync::Arc;
use tl_core::Result;

pub(super) struct Planned {
    /// Resolved over the tagged tables, before any optimization.
    pub plan: LogicalPlan,
    /// The tagged result schema.
    pub schema: SchemaRef,
    pub optimized: LogicalPlan,
}

/// `prepare` runs on the plan as resolved, before blob comparisons change.
pub(super) fn planned(
    state: &SessionState,
    request: PreparedQuery,
    tables: &Tables<'_>,
    prepare: impl Fn(LogicalPlan) -> DfResult<LogicalPlan>,
) -> Result<Planned> {
    let optimize = |request, untagged| {
        let plan = prepare(schema::plan(state, request, tables, untagged)?).map_err(sql_error)?;
        let keyed = super::blobs::keyed(plan.clone()).map_err(sql_error)?;
        Ok::<_, tl_core::Error>((plan, state.optimize(&keyed).map_err(sql_error)?))
    };
    let (plan, mut optimized) = optimize(request.clone(), false)?;
    let schema = optimized.schema().inner().clone();
    if reads_tags(&optimized)? {
        optimized = optimize(request, true)?.1;
    }
    Ok(Planned { plan, schema, optimized })
}

/// Unread columns are gone from an optimized plan.
fn reads_tags(plan: &LogicalPlan) -> Result<bool> {
    let mut found = false;
    plan.apply_with_subqueries(|node| {
        found |= matches!(node, LogicalPlan::TableScan(_))
            && node.schema().fields().iter().any(|field| untagged(field.data_type()).is_some());
        Ok(if found { TreeNodeRecursion::Stop } else { TreeNodeRecursion::Continue })
    })
    .map_err(sql_error)?;
    Ok(found)
}

/// The same type without nested metadata, or None if it has none.
fn untagged(ty: &DataType) -> Option<DataType> {
    let field = |field: &FieldRef| {
        let nested = untagged(field.data_type());
        (nested.is_some() || !field.metadata().is_empty()).then(|| {
            let ty = nested.unwrap_or_else(|| field.data_type().clone());
            Arc::new(Field::new(field.name(), ty, field.is_nullable()))
        })
    };
    match ty {
        DataType::List(item) => field(item).map(DataType::List),
        DataType::FixedSizeList(item, width) => field(item).map(|item| DataType::FixedSizeList(item, *width)),
        DataType::Struct(fields) => {
            let plain: Vec<_> = fields.iter().map(field).collect();
            plain.iter().any(Option::is_some).then(|| {
                let fields =
                    plain.into_iter().zip(fields).map(|(new, old)| new.unwrap_or_else(|| old.clone()));
                DataType::Struct(fields.collect())
            })
        }
        _ => None,
    }
}

fn plain(schema: &Schema) -> SchemaRef {
    let fields = schema.fields().iter().map(|field| match untagged(field.data_type()) {
        Some(ty) => Arc::new(field.as_ref().clone().with_data_type(ty)),
        None => field.clone(),
    });
    Arc::new(Schema::new(fields.collect::<Vec<_>>()))
}

/// A bound table as DataFusion runs on it.
#[derive(Debug)]
pub(super) struct Untagged {
    table: Arc<dyn TableProvider>,
    schema: SchemaRef,
}

impl Untagged {
    pub fn new(table: Arc<dyn TableProvider>) -> Self {
        Self { schema: plain(&table.schema()), table }
    }
}

#[async_trait]
impl TableProvider for Untagged {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
    fn table_type(&self) -> TableType {
        self.table.table_type()
    }
    fn supports_filters_pushdown(&self, filters: &[&Expr]) -> DfResult<Vec<TableProviderFilterPushDown>> {
        self.table.supports_filters_pushdown(filters)
    }
    async fn scan(
        &self,
        session: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let scan = self.table.scan(session, projection, filters, limit).await?;
        let scan = scan
            .downcast_ref::<StreamingTableExec>()
            .ok_or_else(|| internal_datafusion_err!("expected a streamed SQL input"))?;
        let schema = plain(scan.partition_schema());
        let partitions = scan.partitions().iter().map(|tagged| {
            Arc::new(Partition { tagged: tagged.clone(), schema: schema.clone() }) as Arc<dyn PartitionStream>
        });
        let partitions = partitions.collect();
        Ok(Arc::new(StreamingTableExec::try_new(schema, partitions, None, [], false, limit)?))
    }
}

#[derive(Debug)]
struct Partition {
    tagged: Arc<dyn PartitionStream>,
    schema: SchemaRef,
}

impl PartitionStream for Partition {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }
    fn execute(&self, ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let schema = self.schema.clone();
        let batches = self.tagged.execute(ctx).map(move |batch| {
            types::rebind(batch?, &schema, &types::Mode::Native)
                .map_err(|e| datafusion::common::DataFusionError::External(Box::new(e)))
        });
        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), batches))
    }
}
