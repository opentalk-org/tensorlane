//! The Lance table provider for every SQL read. It differs from `lance::datafusion::
//! LanceTableProvider` in one setting: pushed-down filters late-materialize every projected
//! column. Lance's default mixes early and late columns, and that path loses the field
//! metadata of nested struct fields (`fg.class`, `fg.blob`), so the scan fails.

use std::sync::Arc;

use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::datasource::{TableProvider, TableType};
use datafusion::error::DataFusionError;
use datafusion::logical_expr::{Expr, TableProviderFilterPushDown};
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use lance::Dataset;
use lance::dataset::scanner::MaterializationStyle;

#[derive(Debug)]
pub(crate) struct LanceProvider {
    dataset: Arc<Dataset>,
    schema: arrow::datatypes::SchemaRef,
    /// A column Lance computes, last in `schema`.
    extra: Option<Extra>,
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum Extra {
    /// `_rowaddr`, each row's address in this version.
    RowAddr,
    /// `_rowoffset`, each row's index in this version.
    RowOffset,
}

impl Extra {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Extra::RowAddr => "_rowaddr",
            Extra::RowOffset => "_rowoffset",
        }
    }
}

pub(crate) fn lance_provider(ds: Dataset) -> Arc<LanceProvider> {
    let schema = Arc::new(arrow::datatypes::Schema::from(ds.schema()));
    Arc::new(LanceProvider {
        dataset: Arc::new(ds),
        schema,
        extra: None,
    })
}

/// [`lance_provider`] with `extra` as a last column.
pub(crate) fn extra_provider(ds: Dataset, extra: Extra) -> Arc<LanceProvider> {
    let mut fields: Vec<arrow::datatypes::FieldRef> = arrow::datatypes::Schema::from(ds.schema())
        .fields()
        .iter()
        .cloned()
        .collect();
    fields.push(Arc::new(arrow::datatypes::Field::new(
        extra.name(),
        arrow::datatypes::DataType::UInt64,
        true,
    )));
    Arc::new(LanceProvider {
        dataset: Arc::new(ds),
        schema: Arc::new(arrow::datatypes::Schema::new(fields)),
        extra: Some(extra),
    })
}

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
        let last = self.schema.fields().len() - 1;
        let projection = match (projection, self.extra) {
            (Some(p), _) => Some(p.clone()),
            (None, Some(_)) => Some((0..=last).collect()),
            (None, None) => None,
        };
        if let Some(projection) = projection {
            let columns: Vec<&str> = projection
                .iter()
                .filter(|i| !matches!(self.extra, Some(Extra::RowAddr)) || **i != last)
                .map(|i| self.schema.field(*i).name().as_str())
                .collect();
            if matches!(self.extra, Some(Extra::RowAddr)) && projection.contains(&last) {
                scan.with_row_address();
            }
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
        match self.extra {
            Some(Extra::RowOffset) => Ok(plan
                .transform_up(|node| {
                    Ok(match node.name() == "AddRowOffsetExec" {
                        true => Transformed::yes(Arc::new(UnknownStatistics::new(node)) as _),
                        false => Transformed::no(node),
                    })
                })?
                .data),
            _ => Ok(plan),
        }
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> datafusion::common::Result<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Exact; filters.len()])
    }
}

/// Its input without statistics. Lance 13's `AddRowOffsetExec` reports its input's column
/// statistics, one column short, and DataFusion's planner indexes past them.
#[derive(Debug)]
struct UnknownStatistics {
    input: Arc<dyn ExecutionPlan>,
}

impl UnknownStatistics {
    fn new(input: Arc<dyn ExecutionPlan>) -> UnknownStatistics {
        UnknownStatistics { input }
    }
}

impl DisplayAs for UnknownStatistics {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "UnknownStatistics")
    }
}

impl ExecutionPlan for UnknownStatistics {
    fn name(&self) -> &str {
        "UnknownStatistics"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(UnknownStatistics::new(children.remove(0))))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<datafusion::execution::TaskContext>,
    ) -> datafusion::common::Result<datafusion::execution::SendableRecordBatchStream> {
        self.input.execute(partition, context)
    }
}

/// A stored view kept as position references: its rows read from its input at the version
/// the references name (`crate::tables::read_refs`), only the projected columns.
#[derive(Debug)]
pub(crate) struct RefProvider {
    refs: Dataset,
    input: Dataset,
    target: crate::tables::RefTarget,
    schema: arrow::datatypes::SchemaRef,
}

pub(crate) fn ref_provider(
    refs: Dataset,
    input: Dataset,
    target: crate::tables::RefTarget,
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
    target: crate::tables::RefTarget,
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
        let rows = crate::tables::read_refs(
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
