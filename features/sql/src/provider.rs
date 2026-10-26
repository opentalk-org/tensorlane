//! The Lance table provider for every SQL read. It differs from `lance::datafusion::
//! LanceTableProvider` in one setting: pushed-down filters late-materialize every projected
//! column. Lance's default mixes early and late columns, and that path loses the field
//! metadata of nested struct fields (`fg.class`, `fg.blob`), so the scan fails.

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::datasource::{TableProvider, TableType};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_plan::ExecutionPlan;
use lance::Dataset;
use lance::dataset::scanner::MaterializationStyle;

#[derive(Debug)]
pub(crate) struct LanceProvider {
    dataset: Arc<Dataset>,
    schema: arrow::datatypes::SchemaRef,
    /// The last column is `_rowaddr`, each row's address in this version.
    addressed: bool,
}

pub(crate) fn lance_provider(ds: Dataset) -> Arc<LanceProvider> {
    let schema = Arc::new(arrow::datatypes::Schema::from(ds.schema()));
    Arc::new(LanceProvider {
        dataset: Arc::new(ds),
        schema,
        addressed: false,
    })
}

/// [`lance_provider`] with the row address as a last column, `_rowaddr`.
pub(crate) fn addressed_provider(ds: Dataset) -> Arc<LanceProvider> {
    let mut fields: Vec<arrow::datatypes::FieldRef> = arrow::datatypes::Schema::from(ds.schema())
        .fields()
        .iter()
        .cloned()
        .collect();
    fields.push(Arc::new(arrow::datatypes::Field::new(
        ROWADDR,
        arrow::datatypes::DataType::UInt64,
        true,
    )));
    Arc::new(LanceProvider {
        dataset: Arc::new(ds),
        schema: Arc::new(arrow::datatypes::Schema::new(fields)),
        addressed: true,
    })
}

/// The row address column of [`addressed_provider`].
pub(crate) const ROWADDR: &str = "_rowaddr";

#[async_trait]
impl TableProvider for LanceProvider {
    fn schema(&self) -> arrow::datatypes::SchemaRef {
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
        let addr = self.schema.fields().len() - 1;
        if self.addressed && projection.is_none_or(|p| p.contains(&addr)) {
            scan.with_row_address();
        }
        let projection = match (projection, self.addressed) {
            (Some(p), _) => Some(p.clone()),
            (None, true) => Some((0..addr).collect()),
            (None, false) => None,
        };
        if let Some(projection) = projection {
            let columns: Vec<&str> = projection
                .iter()
                .filter(|i| !self.addressed || **i != addr)
                .map(|i| self.schema.field(*i).name().as_str())
                .collect();
            scan.project(&columns)?;
        }
        if let Some(filter) = filters
            .iter()
            .cloned()
            .map(crate::current::unwrap_current)
            .reduce(Expr::and)
        {
            scan.filter_expr(filter);
            scan.materialization_style(MaterializationStyle::AllLate);
        }
        scan.limit(limit.map(|l| l as i64), None)?;
        scan.scan_in_order(false);
        scan.create_plan().await.map_err(DataFusionError::from)
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> datafusion::common::Result<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Exact; filters.len()])
    }
}

/// A stored view kept as position references: its rows read from its input at the version
/// the references name (`fg_tables::read_refs`), only the projected columns.
#[derive(Debug)]
pub(crate) struct RefProvider {
    refs: Dataset,
    input: Dataset,
    target: fg_tables::RefTarget,
    schema: arrow::datatypes::SchemaRef,
}

pub(crate) fn ref_provider(
    refs: Dataset,
    input: Dataset,
    target: fg_tables::RefTarget,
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
    fn schema(&self) -> arrow::datatypes::SchemaRef {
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
        let part = RefPartition {
            refs: self.refs.clone(),
            input: self.input.clone(),
            target: self.target.clone(),
            schema: match &columns {
                Some(_) => Arc::new(self.schema.project(projection.unwrap())?),
                None => self.schema.clone(),
            },
            columns,
        };
        let schema = part.schema.clone();
        Ok(Arc::new(
            datafusion::physical_plan::streaming::StreamingTableExec::try_new(
                schema,
                vec![Arc::new(part)],
                None,
                Vec::<datafusion::physical_expr::LexOrdering>::new(),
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
    target: fg_tables::RefTarget,
    columns: Option<Vec<String>>,
    schema: arrow::datatypes::SchemaRef,
}

impl datafusion::physical_plan::streaming::PartitionStream for RefPartition {
    fn schema(&self) -> &arrow::datatypes::SchemaRef {
        &self.schema
    }

    fn execute(
        &self,
        _ctx: Arc<datafusion::execution::TaskContext>,
    ) -> datafusion::execution::SendableRecordBatchStream {
        use futures::TryStreamExt;
        let schema = self.schema.clone();
        let rows = fg_tables::read_refs(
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
        Box::pin(datafusion::physical_plan::stream::RecordBatchStreamAdapter::new(schema, stream))
    }
}
