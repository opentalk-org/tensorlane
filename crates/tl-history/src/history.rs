use tl_owner::Owner;
use tl_pack::Scoped;
use tl_run::StoreId;

/// Published history of one store. Obtaining it grants nothing beyond the owner handle
/// it borrows.
pub struct History<'a, S> {
    pub(crate) owner: &'a Owner<S>,
}

pub fn history<S>(owner: &Owner<S>) -> History<'_, S> {
    History { owner }
}

impl<S> Clone for History<'_, S> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<S> Copy for History<'_, S> {}

impl<S> Scoped for History<'_, S> {
    fn store(&self) -> &StoreId {
        self.owner.store()
    }
}
