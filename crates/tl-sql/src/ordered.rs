//! Run stateless physical transforms in bounded, ordered page tasks.
//! The source is opened once. It has already projected the scan and
//! numbered any filter input, so positions never restart at a task boundary.
use arrow_array::RecordBatch;
use datafusion::{
    arrow::datatypes::SchemaRef,
    common::{DataFusionError, Result, runtime::SpawnedTask},
    execution::{SendableRecordBatchStream, TaskContext},
    physical_plan::{
        ExecutionPlan, execute_stream,
        execution_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions},
        filter::FilterExec,
        projection::ProjectionExec,
        stream::RecordBatchStreamAdapter,
        streaming::{PartitionStream, StreamingTableExec},
    },
};
use futures::{StreamExt, TryStreamExt, stream};
use std::sync::Arc;

type Plan = Arc<dyn ExecutionPlan>;

#[derive(Debug)]
struct Page(RecordBatch);

impl PartitionStream for Page {
    fn schema(&self) -> &SchemaRef {
        self.0.schema_ref()
    }
    fn execute(&self, _: Arc<TaskContext>) -> SendableRecordBatchStream {
        Box::pin(RecordBatchStreamAdapter::new(self.0.schema(), stream::iter([Ok(self.0.clone())])))
    }
}

pub(super) fn execute(plan: Plan, ctx: Arc<TaskContext>, width: usize) -> Result<SendableRecordBatchStream> {
    let mut transforms = vec![];
    let mut source = &plan;
    while source.fetch().is_none() && (source.is::<FilterExec>() || source.is::<ProjectionExec>()) {
        transforms.push(source.clone());
        source = source.children()[0];
    }
    // A LIMIT, ordering, join, window or aggregate must see the whole input.
    if transforms.is_empty() || !source.is::<StreamingTableExec>() || source.fetch().is_some() {
        return execute_stream(plan, ctx);
    }
    let input = execute_stream(source.clone(), ctx.clone())?;
    let transforms = Arc::new(transforms);
    let output = input
        .map(move |batch| {
            let transforms = transforms.clone();
            let ctx = ctx.clone();
            async move {
                let page = batch?;
                // One finite page per task also flushes DataFusion's filter
                // coalescer without having to await the next producer page.
                let task = SpawnedTask::spawn(async move {
                    let mut chunk: Plan = Arc::new(StreamingTableExec::try_new(
                        page.schema(),
                        vec![Arc::new(Page(page))],
                        None,
                        [],
                        false,
                        None,
                    )?);
                    for step in transforms.iter().rev() {
                        chunk = step.clone().replace_children(
                            vec![chunk],
                            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Keep),
                        )?;
                    }
                    execute_stream(chunk, ctx)?.try_collect::<Vec<_>>().await
                });
                let pages = task
                    .join()
                    .await
                    .map_err(|e| DataFusionError::Execution(format!("SQL worker failed: {e}")))??;
                Ok::<_, DataFusionError>(stream::iter(pages.into_iter().map(Ok)))
            }
        })
        .buffered(width)
        .try_flatten();
    Ok(Box::pin(RecordBatchStreamAdapter::new(plan.schema(), output)))
}
