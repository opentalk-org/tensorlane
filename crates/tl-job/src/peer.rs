//! Open inputs can have an unknown length, but their producer, projection
//! and lease are fixed. A planner blocker alone is never executable.
use super::*;

impl Execution {
    pub(super) fn validate_peer(&self) -> Result<()> {
        let WorkVolume::Dynamic { blocked_by } = &self.stage.volume else { unreachable!() };
        let mut ids = Set::new();
        if !self.operation.pulls_from(blocked_by)
            || !match &self.operation.kind {
                OpKind::Sql(_) | OpKind::Compute{shape:tl_graph::ComputeShape::Map1To1,..}=>matches!(self.stage.work,WorkKind::Dynamic),
                OpKind::Compute{..}=>matches!(self.stage.work,WorkKind::Bucketed),
                _=>false,
            }
            || !matches!(self.stage.mask,MaskSpec::None)
            || !matches!(self.stage.row_filter,tl_work::RowFilter::All)
            || !self.stage.checkpoints.is_empty()
            || self.units.len()!=1
            || !self.inputs.values().all(|input|matches!(input,JobInput::Peer{worker,stream} if !worker.0.is_empty() && !stream.is_empty() && ids.insert(stream)))
        {
            return Err(invalid("expected an admitted live subscription"));
        }
        Ok(())
    }
}
