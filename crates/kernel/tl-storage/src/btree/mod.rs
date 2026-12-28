//! Generic copy-on-write B+Tree over arbitrary byte keys and values.
mod diff;
mod output;
mod page;
mod scan;
mod update;

use std::collections::HashMap;

use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt, stream};
use tl_core::{Result, runtime};
use tl_types::{PackId, PagePtr};

use self::page::{Entry, Link, MAX_PAGE, Page};
use crate::span::{Expected, Span};
use crate::storage::KernelStorage;
use crate::{SlabTier, TreePage};

pub(crate) use diff::diff;
pub use scan::TreeScans;
pub(crate) use update::update;

/// Sibling pages requested together. Neighbors written by one update coalesce into one range read.
const READ_AHEAD: usize = 16;
/// Pages that point lookups hold at once, in several requests.
const LOOKUP_PAGES: usize = 256;
const LOOKUP_READS: usize = 4;

fn manifest_key(id: PackId) -> String {
    format!("manifests/{id:032x}.mpk")
}

fn page_span(store: &KernelStorage, ptr: &PagePtr) -> Result<Span> {
    if ptr.len as usize > MAX_PAGE {
        return Err(runtime("tree page exceeds 64 KiB"));
    }
    Ok(Span {
        origin: store.origin(ptr.origin_idx)?,
        key: manifest_key(ptr.mpk_id),
        offset: ptr.offset.into(),
        len: ptr.len as usize,
        expected: Expected::Low(ptr.page_hash),
    })
}

/// Read and verify pages in order, coalescing those in one file.
async fn load(store: &KernelStorage, links: &[Link], tier: SlabTier) -> Result<Vec<Page>> {
    let spans = links.iter().map(|link| page_span(store, &link.ptr)).collect::<Result<_>>()?;
    let bodies = store.fetch(spans, tier).await?;
    let parse = |(link, raw): (&Link, Bytes)| {
        let page = Page::parse(raw, link.ptr.origin_idx)?;
        match link.level {
            Some(level) if level != page.level() => Err(runtime("tree page has the wrong level")),
            _ => Ok(page),
        }
    };
    links.iter().zip(bodies).map(parse).collect()
}

async fn load_one(store: &KernelStorage, link: Link) -> Result<Page> {
    load(store, &[link], SlabTier::default()).await?.pop().ok_or_else(|| runtime("tree page was not read"))
}

/// Read pages of any trees in the order of `pages`.
pub(crate) async fn read_pages(
    store: &KernelStorage,
    pages: &[PagePtr],
    tier: SlabTier,
) -> Result<Vec<TreePage>> {
    let links: Vec<_> = pages.iter().map(|page| Link::root(*page)).collect();
    let open = |page: Page| {
        if page.level() > 0 {
            let children = page.children(0..page.len())?;
            return Ok(TreePage::Internal(children.into_iter().map(|link| link.ptr).collect()));
        }
        Ok(TreePage::Leaf((0..page.len()).map(|i| (page.key(i), page.value(i))).collect()))
    };
    load(store, &links, tier).await?.into_iter().map(open).collect()
}

/// Look up keys, each in its own tree. All paths descend together, and lookups share the pages they have in
/// common.
pub(crate) async fn get_all(
    store: &KernelStorage,
    lookups: &[(PagePtr, &[u8])],
    tier: SlabTier,
) -> Result<Vec<Option<Bytes>>> {
    let mut found = vec![None; lookups.len()];
    let mut level = Grouped::default();
    for (i, (root, _)) in lookups.iter().enumerate() {
        level.add(Link::root(*root), i);
    }
    while !level.pages.is_empty() {
        let groups: Vec<_> = level.pages.chunks(LOOKUP_PAGES).map(<[_]>::to_vec).collect();
        let reads = groups.into_iter().map(|group| async move {
            let links: Vec<_> = group.iter().map(|(link, _)| *link).collect();
            Ok::<_, tl_core::Error>((load(store, &links, tier).await?, group))
        });
        let mut reads = stream::iter(reads.collect::<Vec<_>>()).buffered(LOOKUP_READS);
        let mut next = Grouped::default();
        while let Some((pages, group)) = reads.try_next().await? {
            for (page, i) in
                pages.iter().zip(group).flat_map(|(page, (_, of))| of.into_iter().map(move |i| (page, i)))
            {
                let key = lookups[i].1;
                if page.level() > 0 {
                    next.add(page.child(page.child_for(key))?, i);
                    continue;
                }
                let at = page.below(key);
                if at < page.len() && page.key(at) == key {
                    // A copy, so that a small value does not keep its whole page in memory.
                    found[i] = Some(Bytes::copy_from_slice(&page.value(at)));
                }
            }
        }
        level = next;
    }
    Ok(found)
}

/// Pages in order of first use and the lookups that need each.
#[derive(Default)]
struct Grouped {
    pages: Vec<(Link, Vec<usize>)>,
    known: HashMap<PagePtr, usize>,
}

impl Grouped {
    fn add(&mut self, link: Link, lookup: usize) {
        let at = *self.known.entry(link.ptr).or_insert_with(|| {
            self.pages.push((link, Vec::new()));
            self.pages.len() - 1
        });
        self.pages[at].1.push(lookup);
    }
}
