//! DataFusion sees only a callback bound to one immutable input. Planning a
//! scan, including for EXPLAIN, never invokes application code.
use super::{InputSchema, types};
use arrow_array::RecordBatch;
use async_trait::async_trait;
use datafusion::{
    arrow::datatypes::SchemaRef,
    catalog::{Session, TableProvider},
    common::{DataFusionError, Result as DfResult},
    execution::{SendableRecordBatchStream, TaskContext},
    logical_expr::{Expr, TableType},
    physical_plan::{
        ExecutionPlan,
        stream::RecordBatchStreamAdapter,
        streaming::{PartitionStream, StreamingTableExec},
    },
};
use futures::{
    StreamExt,
    stream::{self, BoxStream},
};
use std::{
    fmt,
    sync::{Arc, Mutex},
};
use tl_core::{Hash, Result, invalid};
use tl_graph::Schema;
use tl_work::Scan;

pub(super) type Input = BoxStream<'static, Result<RecordBatch>>;
pub(super) type Reader = Arc<dyn Fn(Scan<'_>) -> Input + Send + Sync>;

enum Source {
    Stored { root: Hash, fields: Schema, read: Reader },
    Aligned { layout: Arc<super::aligned::Aligned>, read: Reader },
    Pipeline(Mutex<super::replay::Pipeline>),
}

pub(super) struct Table {
    pub(super) native: SchemaRef,
    schema: SchemaRef,
    source: Arc<Source>,
}

impl Table {
    pub fn stored(root: &Hash, fields: &InputSchema, read: Reader, common_blobs: bool) -> Result<Self> {
        if root.is_empty() {
            return Err(invalid("missing SQL input root"));
        }
        let native = types::bound(fields)?;
        Ok(Self {
            schema: super::blobs::bind(fields, &native, common_blobs)?,
            native,
            source: Arc::new(match &fields.aligned {
                Some(layout) if layout.root() == root => Source::Aligned { layout: layout.clone(), read },
                Some(_) => return Err(invalid("wrong SQL row root")),
                None => Source::Stored { root: root.clone(), fields: fields.fields.clone(), read },
            }),
        })
    }
    pub fn pipeline(fields: InputSchema, stream: Input, common_blobs: bool) -> Result<Self> {
        let native = types::bound(&fields)?;
        let schema = super::blobs::bind(&fields, &native, common_blobs)?;
        types::require_layout(&schema)?;
        Ok(Self {
            schema,
            native,
            source: Arc::new(Source::Pipeline(Mutex::new(super::replay::Pipeline::new(stream)))),
        })
    }
}

impl fmt::Debug for Table {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("BoundTable")
    }
}

#[async_trait]
impl TableProvider for Table {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    async fn scan(
        &self,
        _: &dyn Session,
        projection: Option<&Vec<usize>>,
        _: &[Expr],
        limit: Option<usize>,
    ) -> DfResult<Arc<dyn ExecutionPlan>> {
        let columns = projection.cloned().unwrap_or_else(|| (0..self.schema.fields().len()).collect());
        let schema = Arc::new(self.schema.project(&columns)?);
        if let Source::Pipeline(pipeline) = &*self.source {
            pipeline
                .lock()
                .map_err(|_| DataFusionError::Execution("SQL pipeline state poisoned".into()))?
                .register();
        } else {
            types::require_layout(&schema).map_err(external)?;
        }
        let partition = Partition { schema: schema.clone(), source: self.source.clone(), columns };
        Ok(Arc::new(StreamingTableExec::try_new(schema, vec![Arc::new(partition)], None, [], false, limit)?))
    }
}

struct Partition {
    schema: SchemaRef,
    source: Arc<Source>,
    columns: Vec<usize>,
}
impl fmt::Debug for Partition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("BoundScan").field(&self.columns).finish()
    }
}

impl PartitionStream for Partition {
    fn schema(&self) -> &SchemaRef {
        &self.schema
    }
    fn execute(&self, ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
        let schema = self.schema.clone();
        let columns = self.columns.clone();
        let stream = match &*self.source {
            Source::Stored { fields, root, read } => {
                // Empty projections preserve cardinality without downloading any payload.
                read(Scan { root, schema: fields, projection: &columns })
            }
            Source::Aligned { layout, read } => match layout.open(&schema, &columns, read) {
                Ok(input) => input,
                Err(e) => return error(schema, e),
            },
            Source::Pipeline(stream) => {
                match stream
                    .lock()
                    .map_err(|_| invalid("SQL pipeline state poisoned"))
                    .and_then(|mut s| s.open(&ctx))
                {
                    Ok(input) => input,
                    Err(e) => return error(schema, e),
                }
            }
        };
        let pipeline = matches!(&*self.source, Source::Pipeline(_));
        let batches = stream.map(move |batch| {
            let batch = batch.map_err(external)?;
            let projected = if pipeline && !columns.iter().copied().eq(0..batch.num_columns()) {
                batch.project(&columns)?
            } else {
                batch
            };
            types::rebind(projected, &schema, &types::Mode::Native).map_err(external)
        });
        Box::pin(RecordBatchStreamAdapter::new(self.schema.clone(), batches))
    }
}

fn external(e: tl_core::Error) -> DataFusionError {
    DataFusionError::External(Box::new(e))
}
fn error(schema: SchemaRef, err: tl_core::Error) -> SendableRecordBatchStream {
    Box::pin(RecordBatchStreamAdapter::new(schema, stream::once(async move { Err(external(err)) })))
}
