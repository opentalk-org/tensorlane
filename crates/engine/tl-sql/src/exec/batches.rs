//! Query results: a schema known before polling and errors in our own terms.
use arrow_array::RecordBatch;
use datafusion::{arrow::datatypes::SchemaRef, common::DataFusionError};
use futures::{Stream, StreamExt, stream::BoxStream};
use std::{
    pin::Pin,
    task::{Context, Poll},
};
use tl_core::{Error, Result, runtime};

pub(crate) fn execution_error(error: DataFusionError) -> Error {
    if let DataFusionError::ResourcesExhausted(reason) = error.find_root() {
        let resource = if reason.contains("disk space") { "disk" } else { "memory" };
        return runtime(format!("SQL operator {resource} budget exhausted: {reason}"));
    }
    if let DataFusionError::External(e) = error.find_root()
        && let Some(source) = e.downcast_ref::<Error>()
    {
        return source.clone();
    }
    runtime(format!("SQL execution failed: {error}"))
}

/// The schema is available before polling, even for an empty result.
pub struct Batches {
    schema: SchemaRef,
    inner: Option<BoxStream<'static, Result<RecordBatch>>>,
}

impl Batches {
    pub fn new(schema: SchemaRef, stream: impl Stream<Item = Result<RecordBatch>> + Send + 'static) -> Self {
        Self { schema, inner: Some(stream.boxed()) }
    }

    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }
}

impl Stream for Batches {
    type Item = Result<RecordBatch>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let Some(stream) = self.inner.as_mut() else { return Poll::Ready(None) };
        let next = stream.as_mut().poll_next(cx);
        if matches!(next, Poll::Ready(None | Some(Err(_)))) {
            self.inner = None
        }
        next
    }
}
