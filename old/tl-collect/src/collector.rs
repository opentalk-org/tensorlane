use tl_owner::Owner;
use tl_pack::Scoped;
use tl_run::StoreId;

/// Retention and space of one store. Obtaining it grants nothing beyond the
/// owner handle it borrows: deletion also needs the `Cleanup` capability.
pub struct Collector<'a, S> {
    pub(crate) owner: &'a Owner<S>,
}

pub fn collector<S>(owner: &Owner<S>) -> Collector<'_, S> {
    Collector { owner }
}

impl<S> Clone for Collector<'_, S> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<S> Copy for Collector<'_, S> {}

impl<S> Scoped for Collector<'_, S> {
    fn store(&self) -> &StoreId {
        self.owner.store()
    }
}
