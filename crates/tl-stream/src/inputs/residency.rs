//! Derive worker disk residency from `PersistMode`, upgrading any read of a
//! `PersistMode::Disk` producer to `pin` even for non-disk consumers.
use super::RemoteInputs;
use tl_core::Result;
use tl_graph::{OpNode, PersistMode};
use tl_pack::Residency;

impl RemoteInputs {
    pub fn partition_cache(&self) -> Option<tl_pack::PartitionCache> {
        self.disk.as_ref()?.partitions()
    }

    pub fn residency(&mut self, store: &tl_run::StoreId, node: &OpNode) -> Result<()> {
        let own = Residency::joined(store, node.persist)?;
        let pin = if node.persist == PersistMode::Disk {
            own.clone()
        } else if self.pin_blobs || !self.pinned.is_empty() {
            Residency::joined(store, PersistMode::Disk)?
        } else {
            None
        };
        self.disk = own.clone();
        self.blob_disk = if self.pin_blobs { pin.clone() } else { own.clone() };
        for grants in std::iter::once(&mut self.grants).chain(self.gathered.values_mut().map(|(g, _)| g)) {
            for (root, grant) in grants.root_columns() {
                grant.disk = if self.pinned.contains(root) { pin.clone() } else { own.clone() };
            }
        }
        self.page_residency(own, pin);
        Ok(())
    }

    /// Whether a plain input root arrives page by page.
    pub fn paged(&self) -> bool {
        self.grants.paged()
    }

    /// Supplies the channel through which the worker requests later pages.
    pub fn set_pager(&mut self, pager: tl_pack::Pager) {
        self.grants.set_pager(pager);
    }

    /// Later pages are cached like the first: wrap the pager to apply the
    /// residency `residency` gave the granted columns.
    pub(crate) fn page_residency(&mut self, own: Option<Residency>, pin: Option<Residency>) {
        let Some(inner) = self.grants.pager() else { return };
        let pinned = self.pinned.clone();
        self.grants.set_pager(std::sync::Arc::new(move |root, start| {
            let (inner, pinned, own, pin) = (inner.clone(), pinned.clone(), own.clone(), pin.clone());
            Box::pin(async move {
                let mut page = inner(root, start).await?;
                for (root, grant) in page.root_columns() {
                    grant.disk = if pinned.contains(root) { pin.clone() } else { own.clone() };
                }
                Ok(page)
            })
        }));
    }
}
