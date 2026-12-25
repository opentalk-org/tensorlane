//! Output order of bundled ports, independent of their physical blocks.
use super::BlockInfo;
use arrow_array::RecordBatch;
use serde::{Deserialize, Serialize};
use tl_core::{Error, Hash, Result};
use tl_graph::{OpKind, OpNode};

#[derive(Serialize, Deserialize)]
pub struct PortSpan {
    pub port: String,
    pub parent: Option<u64>,
    pub group: Option<Hash>,
    pub rows: usize,
    pub keys: Vec<Hash>,
}

impl PortSpan {
    pub fn keys(batch: &RecordBatch, fields: &[usize]) -> Result<Vec<Hash>> {
        let arrays = fields
            .iter()
            .map(|&i| batch.columns().get(i).cloned().ok_or(Error::PlanStale))
            .collect::<Result<Vec<_>>>()?;
        tl_columns::hash_rows(&arrays)
    }

    pub fn bind(
        op: &OpNode,
        port: &str,
        parent: Option<u64>,
        group: Option<Hash>,
        batch: &RecordBatch,
    ) -> Result<Self> {
        let schema = op.outputs.get(port).ok_or(Error::PlanStale)?;
        tl_columns::validate_batch(schema, batch)?;
        let OpKind::Compute { call, .. } = &op.kind else { return Err(Error::PlanStale) };
        let fields = call
            .key
            .iter()
            .map(|name| schema.iter().position(|f| f.name == *name).ok_or(Error::PlanStale))
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            port: port.into(),
            parent,
            group,
            rows: batch.num_rows(),
            keys: Self::keys(batch, &fields)?,
        })
    }
}

#[derive(Serialize, Deserialize)]
/// The owner decodes blocks into its own checked type.
pub enum PortMessage<B = BlockInfo> {
    Spans(Vec<PortSpan>),
    Block(String, B),
    Actor(crate::actor::ActorReceipt),
    Closed(u64),
}
