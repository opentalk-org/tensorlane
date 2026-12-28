//! Administration of the catalog database: backup, mirroring, Git archives
//! and hosted control records.
use crate::Owner;
pub(crate) mod backup;
pub(crate) mod control;
mod git;
mod mirror;

#[cfg(test)]
mod tests;

/// Administrative operations over one owner. Obtaining it grants nothing
/// beyond the owner handle it borrows.
pub struct Admin<'a, S> {
    pub(crate) owner: &'a Owner<S>,
}

impl<S> Clone for Admin<'_, S> {
    fn clone(&self) -> Self {
        *self
    }
}
impl<S> Copy for Admin<'_, S> {}

impl<S> Owner<S> {
    pub fn admin(&self) -> Admin<'_, S> {
        Admin { owner: self }
    }
}
