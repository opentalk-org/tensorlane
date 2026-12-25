//! A trusted worker can assemble visible data from signed slices. An
//! exported grant must never cover cells hidden from its recipient.
use super::*;

type Reads = Map<usize, Vec<ReadGrant>>;

impl QueryGrants {
    /// Reads every granted extent, later pages included, from a local store.
    pub fn bind_override(&mut self, root: &std::path::Path, store: &tl_run::StoreId) -> Result<()> {
        for grant in self.columns() {
            grant.bind_override(root, store)?;
        }
        if let Some(pager) = self.pager() {
            let (directory, store) = (root.to_owned(), store.clone());
            self.set_pager(std::sync::Arc::new(move |root, start| {
                let (page, directory, store) = (pager(root, start), directory.clone(), store.clone());
                Box::pin(async move {
                    let mut page = page.await?;
                    page.bind_override(&directory, &store)?;
                    Ok(page)
                })
            }));
        }
        Ok(())
    }

    pub fn require_materialized(&self) -> Result<()> {
        if self.blocks.values().flatten().any(|b| !b.slices.is_empty()) {
            return Err(Error::PermissionDenied("shared transfers require materialized columns".into()));
        }
        Ok(())
    }
}

pub(super) async fn read<F: Future<Output = Result<bytes::Bytes>> + Send + 'static>(
    columns: &Reads,
    slices: Option<&overlay::OverlaySlices>,
    index: usize,
    rows: usize,
    budget: Option<&InspectionBudget>,
    read: impl Fn(ReadGrant) -> F + Send,
) -> Result<arrow_array::ArrayRef> {
    let grants = columns.get(&index).ok_or_else(|| invalid("unassigned remote column"))?;
    if let Some(b) = budget {
        for grant in grants {
            b.charge(grant.bytes())?;
        }
    }
    if let Some(overlay) = slices {
        let pages = stream::iter(grants.clone()).then(move |grant| {
            let bytes = read(grant);
            async move { tl_columns::decode_column(bytes.await?).await }
        });
        return overlay.assemble(rows as u64, true, pages).await;
    }
    let [grant] = grants.as_slice() else { return Err(Error::PlanStale) };
    tl_columns::decode_column(read(grant.clone()).await?).await
}

/// Column grants by root and block.
impl QueryGrants {
    pub fn widths(&self, parent: &Hash) -> Result<Vec<usize>> {
        Ok(self.blocks.get(parent).ok_or(Error::PlanStale)?.iter().map(|b| b.rows).collect())
    }

    pub fn columns(&mut self) -> impl Iterator<Item = &mut ReadGrant> {
        self.blocks.values_mut().flatten().flat_map(|b| b.columns.values_mut().flatten())
    }

    pub fn root_columns(&mut self) -> impl Iterator<Item = (&Hash, &mut ReadGrant)> {
        self.blocks.iter_mut().flat_map(|(root, blocks)| {
            blocks.iter_mut().flat_map(move |b| b.columns.values_mut().flatten().map(move |g| (root, g)))
        })
    }
}
