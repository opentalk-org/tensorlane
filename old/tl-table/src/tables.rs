use tl_owner::Owner;
use tl_pack::Scoped;
use tl_run::StoreId;

/// Tables of one store. Obtaining it grants nothing beyond the owner handle
/// it borrows.
pub struct Tables<'a, S> {
    pub(crate) owner: &'a Owner<S>,
}

pub fn tables<S>(owner: &Owner<S>) -> Tables<'_, S> {
    Tables { owner }
}

impl<S> Clone for Tables<'_, S> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<S> Copy for Tables<'_, S> {}

impl<S> Scoped for Tables<'_, S> {
    fn store(&self) -> &StoreId {
        self.owner.store()
    }
}
