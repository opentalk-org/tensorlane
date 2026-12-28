//! Ordered comparison of two trees that never opens a subtree both of them share.
use std::cmp::Ordering;

use bytes::Bytes;
use futures_util::stream;
use tl_core::Result;
use tl_types::PagePtr;

use super::page::{Link, Page};
use super::{Entry, READ_AHEAD, load};
use crate::storage::KernelStorage;
use crate::{SlabTier, TreeDiffItem, TreeDiffStream};

pub(crate) fn diff(store: KernelStorage, a: Option<&PagePtr>, b: Option<&PagePtr>) -> TreeDiffStream {
    if a == b {
        return Box::pin(stream::empty());
    }
    let state = Diff { store, left: Side::default(), right: Side::default() };
    let mut roots = Some((a.copied(), b.copied()));
    Box::pin(stream::try_unfold(state, move |mut diff| {
        let roots = roots.take();
        async move {
            if let Some((a, b)) = roots {
                diff.start(a, b).await?;
            }
            Ok(diff.next().await?.map(|item| (item, diff)))
        }
    }))
}

struct Diff {
    store: KernelStorage,
    left: Side,
    right: Side,
}

/// What is left of one tree: the rest of an open leaf, then unopened subtrees with the next one last.
#[derive(Default)]
struct Side {
    leaf: Option<(Page, usize)>,
    subtrees: Vec<Subtree>,
}

struct Subtree {
    /// Lower bound of its keys.
    key: Bytes,
    link: Link,
    page: Option<Page>,
}

enum Head<'a> {
    Entry(Entry),
    Subtree(&'a Subtree),
    End,
}

/// The next comparison step.
enum Step {
    Emit(Option<TreeDiffItem>),
    Same,
    Shared,
    Open { left: bool, right: bool },
}

impl Side {
    fn head(&self) -> Head<'_> {
        match (&self.leaf, self.subtrees.last()) {
            (Some((page, i)), _) => Head::Entry(Entry { key: page.key(*i), value: page.value(*i) }),
            (None, Some(subtree)) => Head::Subtree(subtree),
            (None, None) => Head::End,
        }
    }

    fn advance(&mut self) {
        self.leaf = self.leaf.take().map(|(page, i)| (page, i + 1)).filter(|(page, i)| *i < page.len());
    }

    /// Whether this tree has the page of the other tree's `subtree`. `None` while the pages at that place
    /// and level are still below an unopened one.
    fn shares(&self, subtree: &Subtree) -> Option<bool> {
        // Equal pages have equal lower bounds.
        let next = self.subtrees.partition_point(|own| own.key > subtree.key);
        match self.subtrees.get(next) {
            Some(own) if own.link.level > subtree.link.level => None,
            Some(own) => Some(own.link.ptr == subtree.link.ptr),
            None => Some(false),
        }
    }

    /// Pages to read before opening the next subtree: its own and those among the following siblings that
    /// `other` certainly lacks. At most `READ_AHEAD` pages per level are ever held unopened.
    fn wanted(&self, other: &Side) -> Vec<usize> {
        let Some((next, siblings)) = self.subtrees.split_last() else { return Vec::new() };
        if next.page.is_some() {
            return Vec::new();
        }
        let ahead = siblings.iter().enumerate().rev();
        let ahead = ahead.take_while(|(_, sibling)| sibling.link.level == next.link.level);
        let ahead = ahead.map_while(|(i, sibling)| Some((i, other.shares(sibling)?)));
        let ahead = ahead.filter_map(|(i, shared)| (!shared).then_some(i));
        [siblings.len()].into_iter().chain(ahead).take(READ_AHEAD).collect()
    }

    /// Replace the next subtree by the content of its page.
    fn open(&mut self) -> Result<()> {
        let Some(page) = self.subtrees.pop().and_then(|subtree| subtree.page) else { return Ok(()) };
        if page.level() == 0 {
            self.leaf = (page.len() > 0).then_some((page, 0));
            return Ok(());
        }
        for (i, link) in page.children(0..page.len())?.into_iter().enumerate().rev() {
            self.subtrees.push(Subtree { key: page.key(i), link, page: None });
        }
        Ok(())
    }
}

fn item(key: Bytes, left: Option<Bytes>, right: Option<Bytes>) -> Step {
    Step::Emit(Some(TreeDiffItem { key, left, right }))
}

impl Diff {
    async fn start(&mut self, a: Option<PagePtr>, b: Option<PagePtr>) -> Result<()> {
        let links: Vec<_> = a.into_iter().chain(b).map(Link::root).collect();
        let mut pages = load(&self.store, &links, SlabTier::default()).await?.into_iter();
        for (side, ptr) in [(&mut self.left, a), (&mut self.right, b)] {
            if let Some((ptr, page)) = ptr.and_then(|ptr| Some((ptr, pages.next()?))) {
                let key = if page.len() > 0 { page.key(0) } else { Bytes::new() };
                let link = Link { ptr, level: Some(page.level()) };
                side.subtrees.push(Subtree { key, link, page: Some(page) });
            }
        }
        Ok(())
    }

    fn step(&self) -> Step {
        match (self.left.head(), self.right.head()) {
            (Head::End, Head::End) => Step::Emit(None),
            (Head::Entry(a), Head::Entry(b)) => match a.key.cmp(&b.key) {
                Ordering::Less => item(a.key, Some(a.value), None),
                Ordering::Greater => item(b.key, None, Some(b.value)),
                Ordering::Equal if a.value == b.value => Step::Same,
                Ordering::Equal => item(a.key, Some(a.value), Some(b.value)),
            },
            (Head::Entry(a), Head::Subtree(b)) if a.key >= b.key => Step::Open { left: false, right: true },
            (Head::Subtree(a), Head::Entry(b)) if b.key >= a.key => Step::Open { left: true, right: false },
            (Head::Entry(a), _) => item(a.key, Some(a.value), None),
            (_, Head::Entry(b)) => item(b.key, None, Some(b.value)),
            (Head::Subtree(a), Head::Subtree(b)) if a.link.ptr == b.link.ptr => Step::Shared,
            (Head::Subtree(a), Head::Subtree(b)) => {
                // Open what starts first. Of two that start together the higher one may contain the other.
                let order = a.key.cmp(&b.key).then(b.link.level.cmp(&a.link.level));
                Step::Open { left: order.is_le(), right: order.is_ge() }
            }
            (left, _) => {
                let left = matches!(left, Head::Subtree(_));
                Step::Open { left, right: !left }
            }
        }
    }

    async fn next(&mut self) -> Result<Option<TreeDiffItem>> {
        loop {
            match self.step() {
                Step::Emit(item) => {
                    if let Some(item) = &item {
                        for (side, value) in [(&mut self.left, &item.left), (&mut self.right, &item.right)] {
                            if value.is_some() {
                                side.advance();
                            }
                        }
                    }
                    return Ok(item);
                }
                Step::Same => {
                    self.left.advance();
                    self.right.advance();
                }
                Step::Shared => {
                    self.left.subtrees.pop();
                    self.right.subtrees.pop();
                }
                Step::Open { left, right } => self.open(left, right).await?,
            }
        }
    }

    async fn open(&mut self, left: bool, right: bool) -> Result<()> {
        let wanted_left = if left { self.left.wanted(&self.right) } else { Vec::new() };
        let wanted_right = if right { self.right.wanted(&self.left) } else { Vec::new() };
        let links = wanted_left.iter().map(|&i| self.left.subtrees[i].link);
        let links: Vec<_> = links.chain(wanted_right.iter().map(|&i| self.right.subtrees[i].link)).collect();
        if !links.is_empty() {
            let mut pages = load(&self.store, &links, SlabTier::default()).await?.into_iter();
            for (side, wanted) in [(&mut self.left, wanted_left), (&mut self.right, wanted_right)] {
                for (i, page) in wanted.into_iter().zip(&mut pages) {
                    side.subtrees[i].page = Some(page);
                }
            }
        }
        if left {
            self.left.open()?;
        }
        if right {
            self.right.open()?;
        }
        Ok(())
    }
}
