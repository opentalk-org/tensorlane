//! Groups of an earlier result that an edit left alone.
use crate::assignment::*;
use tl_stream::{ChangedScopes, EarlierOutput, ScopePlan};

impl<S> JobAccess<S> {
    pub fn retain_groups(
        &mut self,
        node: &OpNode,
        prior: &tl_catalog::Completion,
        index: &tl_work::WorkIndex,
    ) -> Result<()> {
        current(&self.state)?;
        let tl_graph::OpKind::Compute { call, .. } = &node.kind else { return Err(Error::PlanStale) };
        let tl_graph::InvocationScope::Keyed { keys } = call.scope else { return Err(Error::PlanStale) };
        if self.resuming_rows()
            || self.write.output.output.node != node.id
            || prior.overrides
            || index.units > 4096
        {
            return Err(Error::PlanStale);
        }
        let base = self.store.read(|tx, f| tl_history::refresh_base(tx, f, node, prior))?;
        let root = base.port("")?.clone();
        let mut dirty = tl_core::Set::new();
        for start in (0..index.units).step_by(128) {
            for change in self.store.changes(index, start, 128)? {
                let UnitKey::Bucket(id) = change.unit else { return Err(Error::PlanStale) };
                dirty.insert(id);
            }
        }
        if dirty.len() as u64 != index.units {
            return Err(Error::PlanStale);
        }
        let schema = node.outputs.get("").ok_or(Error::PlanStale)?.clone();
        self.recovery.scopes = Some(Box::new(ScopePlan {
            ports: Map::from([(String::new(), EarlierOutput { root, schema, ends: None })]),
            changed: ChangedScopes::Keys(keys as usize, dirty),
        }));
        Ok(())
    }
}
