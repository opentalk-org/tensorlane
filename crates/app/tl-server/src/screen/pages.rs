//! Pages that the command line wants tabs to show.
use std::collections::VecDeque;

use tl_core::Set;
use tl_run::StoreId;

/// Pages of one project, and their size together. Older ones make room for new ones.
const PAGES: usize = 16;
const PAGE_BYTES: usize = 32 << 20;

pub(super) struct Page {
    pub id: u64,
    pub html: String,
    /// Who made it, and the project of their token. The operator's has none.
    pub principal: String,
    pub tenant: Option<StoreId>,
    /// The projects whose readers may see it: that of its maker, or those of the tabs that show it.
    pub projects: Set<String>,
}

/// The oldest first.
#[derive(Default)]
pub(super) struct Pages(VecDeque<Page>);

impl Pages {
    /// Keep a page. Only older ones of the same tenant make room for it.
    pub fn keep(&mut self, page: Page) {
        let tenant = page.tenant.clone();
        self.0.push_back(page);
        let (mut count, mut bytes) = (0, 0);
        let mut kept: VecDeque<_> = std::mem::take(&mut self.0)
            .into_iter()
            .rev()
            .filter(|page| {
                if page.tenant != tenant {
                    return true;
                }
                count += 1;
                bytes += page.html.len();
                count <= PAGES && bytes <= PAGE_BYTES
            })
            .collect();
        kept.make_contiguous().reverse();
        self.0 = kept;
    }

    pub fn find(&self, id: u64) -> Option<&Page> {
        self.0.iter().find(|page| page.id == id)
    }

    pub fn find_mut(&mut self, id: u64) -> Option<&mut Page> {
        self.0.iter_mut().find(|page| page.id == id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pages_only_make_room_for_those_of_their_own_project() {
        let page = |id, tenant: &str, bytes| Page {
            id,
            html: "x".repeat(bytes),
            principal: "p".into(),
            tenant: Some(StoreId(tenant.into())),
            projects: Set::new(),
        };
        let mut pages = Pages::default();
        pages.keep(page(0, "a", 1));
        (1..=PAGES as u64 + 1).for_each(|id| pages.keep(page(id, "b", 1)));
        assert!(pages.find(0).is_some() && pages.find(1).is_none() && pages.find(2).is_some());
        pages.keep(page(100, "b", PAGE_BYTES));
        assert!(pages.find(0).is_some() && pages.find(17).is_none() && pages.find(100).is_some());
        assert_eq!(pages.0.iter().map(|page| page.id).collect::<Vec<_>>(), [0, 100]);
    }
}
