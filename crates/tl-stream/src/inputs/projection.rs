//! A disjoint suffix of a closed, partitionable SQL stage. Only its primary
//! writer can seal output, after both ordered streams close successfully.
use super::RemoteInputs;
use crate::feed::{FeedLink, FeedPipes};
use arrow_array::RecordBatch;
use futures::{
    Stream, StreamExt, TryStreamExt,
    stream::{self, BoxStream},
};
use serde::{Deserialize, Serialize};
use tl_core::{Error, Hash, Map, Result};
use tl_graph::{Schema, SlotKey, SqlSpec};
use tl_work::Scan;

#[derive(Serialize, Deserialize)]
pub struct SqlProjection {
    pub spec: SqlSpec,
    pub first: u64,
    pub grants: tl_pack::QueryGrants,
    pub inputs: Vec<ProjectionInput>,
    pub link: FeedLink,
}

#[derive(Serialize, Deserialize)]
pub struct ProjectionInput {
    pub root: Hash,
    pub schema: Schema,
    pub indices: Vec<usize>,
}

/// The pipe channel of one output column.
pub fn projection_channel(i: usize) -> String {
    format!("projection/{i:04}")
}

impl RemoteInputs {
    pub fn projection_tail(
        &self,
        fields: &Schema,
        filtered: bool,
    ) -> Result<BoxStream<'static, Result<RecordBatch>>> {
        let mut streams = Vec::new();
        let names = fields.iter().map(|f| f.name.as_str()).chain(filtered.then_some("__tl_position"));
        for (i, field) in names.enumerate() {
            match self.pipes.open(&projection_channel(i))? {
                Some(stream) => streams.push((field.to_owned(), stream)),
                None if i == 0 => return Ok(stream::empty().boxed()),
                None => return Err(Error::PlanStale),
            }
        }
        Ok(stream::try_unfold(streams, |mut streams| async move {
            let mut arrays = Vec::new();
            for (name, stream) in &mut streams {
                match stream.try_next().await? {
                    Some(batch) => arrays.push((name.clone(), batch.column(0).clone())),
                    None if arrays.is_empty() => return Ok(None),
                    None => return Err(Error::PlanStale),
                }
            }
            let batch = RecordBatch::try_from_iter(arrays).map_err(tl_core::runtime)?;
            Ok(Some((batch, streams)))
        })
        .boxed())
    }
}

impl SqlProjection {
    pub fn channels(&self) -> &Map<SlotKey, Option<usize>> {
        &self.link.columns
    }

    pub fn inputs(&self) -> Result<Vec<(Schema, BoxStream<'static, Result<RecordBatch>>)>> {
        self.inputs
            .iter()
            .map(|input| {
                let fields = input
                    .indices
                    .iter()
                    .map(|&i| input.schema.get(i).cloned().ok_or(Error::PlanStale))
                    .collect::<Result<_>>()?;
                let rows = self.grants.assigned(Scan {
                    root: &input.root,
                    schema: &input.schema,
                    projection: &input.indices,
                });
                Ok((fields, rows))
            })
            .collect()
    }

    pub async fn publish(
        self,
        pipes: &FeedPipes,
        rows: impl Stream<Item = Result<RecordBatch>> + Send,
    ) -> Result<()> {
        pipes.publish(self.link, rows).await
    }
}
