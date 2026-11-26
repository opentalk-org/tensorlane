//! The Lance table provider for every SQL read (kept, `S/sql/provider.rs`). It differs from
//! `lance::datafusion::LanceTableProvider` in one setting: pushed-down filters
//! late-materialize every projected column (Lance's default loses the field metadata of
//! nested struct fields, `fg.class`, `fg.blob`, and the scan fails). New: `pending` rows of
//! `calls_recent` and the `fg.calls` union (spec 5.48, 5.50). The plan's `Extra` columns
//! (`_rowaddr`, `_rowoffset`) and `extra_provider` had no caller and are gone.

use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::{TableProvider, TableType};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::union::UnionExec;
use lance::Dataset;
use lance::dataset::scanner::MaterializationStyle;

use crate::tables::refs::RefTarget;

/// `pending`: rows of `calls_recent` versions not yet in a fragment (spec 5.50), scanned
/// after the dataset's rows; their schema is `schema`.
#[derive(Debug)]
pub(crate) struct LanceProvider {
    dataset: Arc<Dataset>,
    schema: SchemaRef,
    pending: Option<RecordBatch>,
}

impl LanceProvider {
    fn pending(&self) -> Option<&RecordBatch> {
        self.pending.as_ref().filter(|rows| rows.num_rows() > 0)
    }
}

pub(crate) fn lance_provider(ds: Dataset) -> Arc<LanceProvider> {
    let schema = Arc::new(arrow::datatypes::Schema::from(ds.schema()));
    Arc::new(LanceProvider {
        dataset: Arc::new(ds),
        schema,
        pending: None,
    })
}

/// `calls_recent` ∪ its pending records when `system/calls.lance` does not exist yet
/// (avoids scanning `calls_recent` twice).
pub(crate) fn recent_calls_provider(
    recent: Dataset,
    pending: Option<RecordBatch>,
) -> Arc<dyn TableProvider> {
    let recent_schema = Arc::new(arrow::datatypes::Schema::from(recent.schema()));
    let pending =
        pending.and_then(|b| crate::tables::schema::align_to_schema(&b, &recent_schema).ok());
    Arc::new(LanceProvider {
        dataset: Arc::new(recent),
        schema: recent_schema,
        pending,
    })
}

/// `fg.calls` = the table ∪ `calls_recent` ∪ its pending records (`InputHead.rows`). The
/// engine dedups the union by `(id, op)` (spec 5.48): a record moved from `calls_recent` to
/// `fg.calls` is in both between the move's Append and its Delete.
pub(crate) fn calls_provider(
    calls: Dataset,
    recent: Dataset,
    pending: Option<RecordBatch>,
) -> Arc<dyn TableProvider> {
    let calls = lance_provider(calls);
    let recent_schema = Arc::new(arrow::datatypes::Schema::from(recent.schema()));
    let pending =
        pending.and_then(|b| crate::tables::schema::align_to_schema(&b, &recent_schema).ok());
    let recent = Arc::new(LanceProvider {
        dataset: Arc::new(recent),
        schema: recent_schema,
        pending,
    });
    Arc::new(UnionProvider {
        schema: calls.schema.clone(),
        parts: vec![calls, recent],
    })
}

#[async_trait]
impl TableProvider for LanceProvider {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        let mut scan = self.dataset.scan();
        if let Some(p) = projection {
            let columns: Vec<&str> = p
                .iter()
                .map(|i| self.schema.field(*i).name().as_str())
                .collect();
            scan.project(&columns)?;
        }
        if let Some(filter) = filters
            .iter()
            .cloned()
            .map(crate::sql::current::unwrap_current)
            .reduce(Expr::and)
        {
            scan.filter_expr(filter);
            scan.materialization_style(MaterializationStyle::AllLate);
        }
        scan.limit(limit.map(|l| l as i64), None)?;
        scan.scan_in_order(false);
        let plan = scan.create_plan().await.map_err(DataFusionError::from)?;
        // Filters of the pending rows: the engine's view above re-applies them (Exact is
        // only claimed when there are no pending rows).
        let Some(rows) = self.pending() else {
            return Ok(plan);
        };
        let mem = MemorySourceConfig::try_new_exec(
            &[vec![rows.clone()]],
            self.schema.clone(),
            projection.cloned(),
        )?;
        UnionExec::try_new(vec![plan, mem as Arc<dyn ExecutionPlan>])
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> datafusion::common::Result<Vec<TableProviderFilterPushDown>> {
        let how = if self.pending().is_some() {
            TableProviderFilterPushDown::Inexact
        } else {
            TableProviderFilterPushDown::Exact
        };
        Ok(vec![how; filters.len()])
    }
}

/// The union of providers of one schema (`fg.calls`).
#[derive(Debug)]
struct UnionProvider {
    schema: SchemaRef,
    parts: Vec<Arc<LanceProvider>>,
}

#[async_trait]
impl TableProvider for UnionProvider {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        let mut plans = Vec::with_capacity(self.parts.len());
        for p in &self.parts {
            plans.push(p.scan(state, projection, filters, limit).await?);
        }
        UnionExec::try_new(plans)
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> datafusion::common::Result<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }
}

/// A stored view kept as position references: its rows read from its input at the version
/// the references name (`tables::refs::read_refs`), only the projected columns.
#[derive(Debug)]
pub(crate) struct RefProvider {
    refs: Dataset,
    input: Dataset,
    target: RefTarget,
    schema: SchemaRef,
}

pub(crate) fn ref_provider(
    refs: Dataset,
    input: Dataset,
    target: RefTarget,
) -> fg_core::Result<Arc<RefProvider>> {
    let schema = target.schema(&input)?;
    Ok(Arc::new(RefProvider {
        refs,
        input,
        target,
        schema,
    }))
}

#[async_trait]
impl TableProvider for RefProvider {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    fn table_type(&self) -> TableType {
        TableType::Base
    }

    async fn scan(
        &self,
        _state: &dyn Session,
        projection: Option<&Vec<usize>>,
        _filters: &[Expr],
        _limit: Option<usize>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        let columns = projection.map(|p| {
            p.iter()
                .map(|i| self.schema.field(*i).name().clone())
                .collect::<Vec<_>>()
        });
        let schema = match projection {
            Some(p) => Arc::new(self.schema.project(p)?),
            None => self.schema.clone(),
        };
        let part = RefPartition {
            refs: self.refs.clone(),
            input: self.input.clone(),
            target: self.target.clone(),
            schema: schema.clone(),
            columns,
        };
        let orderings = Vec::<datafusion::physical_expr::LexOrdering>::new();
        Ok(Arc::new(
            datafusion::physical_plan::streaming::StreamingTableExec::try_new(
                schema,
                vec![Arc::new(part)],
                None,
                orderings,
                false,
                None,
            )?,
        ))
    }
}

#[derive(Debug)]
struct RefPartition {
    refs: Dataset,
    input: Dataset,
    target: RefTarget,
    columns: Option<Vec<String>>,
    schema: SchemaRef,
}

impl datafusion::physical_plan::streaming::PartitionStream for RefPartition {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn execute(
        &self,
        _ctx: Arc<datafusion::execution::TaskContext>,
    ) -> datafusion::execution::SendableRecordBatchStream {
        use futures::TryStreamExt;
        let rows = crate::tables::refs::read_refs(
            self.refs.clone(),
            self.input.clone(),
            self.target.clone(),
            self.columns.clone(),
        );
        let stream: futures::stream::BoxStream<'static, datafusion::common::Result<_>> = match rows
        {
            Ok((_, s)) => Box::pin(s.map_err(|e| DataFusionError::External(Box::new(e)))),
            Err(e) => Box::pin(futures::stream::once(async move {
                Err(DataFusionError::External(Box::new(e)))
            })),
        };
        Box::pin(
            datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(
                self.schema.clone(),
                stream,
            ),
        )
    }
}
