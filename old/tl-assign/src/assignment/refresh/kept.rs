//! The last unit of an edit also applies it to the originals under a
//! refreshed table, so a later UNREFRESH still restores the other rows.
use crate::assignment::refresh::*;
use tl_work::WorkIndex;

pub(in crate::assignment) struct Kept {
    pub published: TableRoot,
    pub original: TableRoot,
    pub edit: WorkIndex,
}

impl Kept {
    pub(in crate::assignment) fn bind<S>(
        store: &Owner<S>,
        node: &OpNode,
        before: &Completion,
        edit: Option<&WorkIndex>,
    ) -> Result<Option<Box<Self>>> {
        let Some(edit) = edit.filter(|_| before.overrides) else { return Ok(None) };
        let original = match store.read(|tx, f| tl_history::refresh_base(tx, f, node, before)) {
            Ok(Original::Aligned(root)) => root,
            Ok(Original::Bundle(_)) => return Err(Error::PlanStale),
            // Lost originals leave nothing to restore. The edit stays valid.
            Err(Error::VersionGone(_)) => return Ok(None),
            Err(error) => return Err(error),
        };
        let published = before.ports.get("").ok_or(Error::PlanStale)?.clone();
        Ok(Some(Box::new(Self { published, original, edit: edit.clone() })))
    }
}
