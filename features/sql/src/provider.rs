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
}

pub(crate) fn lance_provider(ds: Dataset) -> Arc<LanceProvider> {
    let schema = Arc::new(arrow::datatypes::Schema::from(ds.schema()));
    Arc::new(LanceProvider {
        dataset: Arc::new(ds),
        schema,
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
        if let Some(projection) = projection {
            let columns: Vec<&str> = projection
                .iter()
                .map(|i| self.schema.field(*i).name().as_str())
                .collect();
            scan.project(&columns)?;
        }
        if let Some(filter) = filters.iter().cloned().reduce(Expr::and) {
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
