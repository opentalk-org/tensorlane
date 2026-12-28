use tl_owner::Owner;
use tl_pack::Scoped;
use tl_run::StoreId;

/// Job assignments, edits and actor services of one store. Obtaining it
/// grants nothing beyond the owner handle it borrows.
pub struct Jobs<'a, S> {
    pub(crate) owner: &'a Owner<S>,
}

pub fn jobs<S>(owner: &Owner<S>) -> Jobs<'_, S> {
    Jobs { owner }
}

impl<S> Clone for Jobs<'_, S> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<S> Copy for Jobs<'_, S> {}

impl<S> Scoped for Jobs<'_, S> {
    fn store(&self) -> &StoreId {
        self.owner.store()
    }
}
