//! Copy-on-write updates of several trees: read all touched paths level by level, rewrite them and upload
//! the new pages of every tree in one `.mpk`.
use std::collections::HashMap;

use bytes::Bytes;
use futures_util::future::BoxFuture;
use tl_core::{Map, Result, invalid, runtime};
use tl_types::PagePtr;

use super::output::{Output, TARGET};
use super::page::{Entry, HEADER, Link, MAX_KEY, MAX_PAGE, Page, link_bytes};
use super::{load, load_one};
use crate::storage::KernelStorage;
use crate::{SlabTier, TreeEdit};

/// A rewritten page below this joins a sibling.
const MIN: usize = MAX_PAGE / 4;

type Edit<'a> = (&'a [u8], Option<&'a Bytes>);

/// One tree and what to change in it.
pub(crate) type TreeUpdate<'a> = (Option<&'a PagePtr>, &'a [TreeEdit]);

pub(crate) async fn update(store: &KernelStorage, updates: &[TreeUpdate<'_>]) -> Result<Vec<PagePtr>> {
    if store.origin(0)? != 0 {
        return Err(invalid("cannot update a tree through an upstream store's origin table"));
    }
    let edits = updates.iter().map(|(_, edits)| normalized(edits)).collect::<Result<Vec<_>>>()?;
    let mut update = Update { store, pages: HashMap::new() };
    let touched = updates.iter().zip(&edits).filter(|(_, edits)| !edits.is_empty());
    let roots = touched.filter_map(|((root, _), edits)| Some((Link::root(**root.as_ref()?), &edits[..])));
    update.prefetch(roots.collect()).await?;
    let mut output = Output::new();
    let mut roots = Vec::with_capacity(updates.len());
    for ((root, _), edits) in updates.iter().zip(&edits) {
        roots.push(match update.apply(*root, edits).await? {
            Changed::Kept(root) => root,
            Changed::New(level, node) => output.write_root(level, node)?,
        });
    }
    output.store(store).await?;
    Ok(roots)
}

/// Sorted edits with the last one of each key.
fn normalized(edits: &[TreeEdit]) -> Result<Vec<Edit<'_>>> {
    let edits: Map<&[u8], Option<&Bytes>> =
        edits.iter().map(|edit| (edit.key.as_slice(), edit.value.as_ref())).collect();
    for (key, value) in &edits {
        let entry = Entry { key: Bytes::new(), value: value.cloned().unwrap_or_default() };
        if key.len() > MAX_KEY || HEADER + key.len() + entry.size() > MAX_PAGE {
            let size = (key.len(), entry.value.len());
            return Err(invalid(format!("tree key and value of {size:?} bytes exceed a 64 KiB page")));
        }
    }
    Ok(edits.into_iter().collect())
}

/// Root of a tree after its edits.
enum Changed {
    Kept(PagePtr),
    New(u8, Node),
}

/// Sorted entries for one or more adjacent pages of one level.
#[derive(Default)]
pub(super) struct Run {
    pub entries: Vec<Entry>,
    pub bytes: usize,
}

impl Run {
    pub fn push(&mut self, entry: Entry) {
        self.bytes += entry.size();
        self.entries.push(entry);
    }
}

/// Children of one or more adjacent internal pages.
pub(super) struct Branch {
    pub children: Vec<Child>,
    /// Size once written, estimated because some children are not written yet.
    bytes: usize,
}

impl Branch {
    fn new(children: Vec<Child>) -> Self {
        let bytes = children.iter().map(Child::entry_bytes).sum();
        Self { children, bytes }
    }
}

/// A changed page before it is written, or several if it outgrew one.
pub(super) enum Node {
    Leaf(Run),
    Internal(Branch),
}

pub(super) enum Child {
    Kept { key: Bytes, link: Link },
    New(Node),
}

impl Node {
    fn is_empty(&self) -> bool {
        match self {
            Self::Leaf(run) => run.entries.is_empty(),
            Self::Internal(branch) => branch.children.is_empty(),
        }
    }

    fn bytes(&self) -> usize {
        match self {
            Self::Leaf(run) => run.bytes,
            Self::Internal(branch) => branch.bytes,
        }
    }

    fn first_key(&self) -> &[u8] {
        match self {
            Self::Leaf(run) => run.entries.first().map_or(&[], |entry| &entry.key),
            Self::Internal(branch) => branch.children.first().map_or(&[], Child::first_key),
        }
    }
}

impl Child {
    fn first_key(&self) -> &[u8] {
        match self {
            Self::Kept { key, .. } => key,
            Self::New(node) => node.first_key(),
        }
    }

    /// Bytes its entries take in the parent.
    fn entry_bytes(&self) -> usize {
        let pages = match self {
            Self::Kept { .. } => 1,
            Self::New(node) => node.bytes().div_ceil(TARGET),
        };
        pages * link_bytes(self.first_key())
    }

    fn is_small(&self) -> bool {
        matches!(self, Self::New(node) if node.bytes() < MIN)
    }
}

struct Update<'a> {
    store: &'a KernelStorage,
    pages: HashMap<PagePtr, Page>,
}

/// The part of `edits` for each child of an internal page.
fn split<'e, 'a>(page: &Page, edits: &'e [Edit<'a>]) -> Vec<(usize, &'e [Edit<'a>])> {
    let mut parts = Vec::new();
    let mut rest = edits;
    while let Some((key, _)) = rest.first() {
        let child = page.child_for(key);
        let count = if child + 1 == page.len() {
            rest.len()
        } else {
            let next = page.key(child + 1);
            rest.partition_point(|(key, _)| *key < next)
        };
        let (part, after) = rest.split_at(count);
        parts.push((child, part));
        rest = after;
    }
    parts
}

impl Update<'_> {
    /// Read every page on the way to an edit with one round trip per level of the deepest tree.
    async fn prefetch(&mut self, mut level: Vec<(Link, &[Edit<'_>])>) -> Result<()> {
        while !level.is_empty() {
            let links: Vec<_> = level.iter().map(|(link, _)| *link).collect();
            let pages = load(self.store, &links, SlabTier::default()).await?;
            let mut next = Vec::new();
            for ((link, edits), page) in level.into_iter().zip(pages) {
                if page.level() > 0 {
                    for (i, part) in split(&page, edits) {
                        next.push((page.child(i)?, part));
                    }
                }
                self.pages.insert(link.ptr, page);
            }
            level = next;
        }
        Ok(())
    }

    async fn apply(&self, root: Option<&PagePtr>, edits: &[Edit<'_>]) -> Result<Changed> {
        let (mut level, mut node) = match root {
            None => (0, Node::Leaf(merge(Vec::new(), edits).unwrap_or_default())),
            Some(root) if edits.is_empty() => return Ok(Changed::Kept(*root)),
            Some(root) => {
                let link = Link::root(*root);
                let Some(node) = self.rewrite(link, edits).await? else { return Ok(Changed::Kept(*root)) };
                (self.page(link).await?.level(), node)
            }
        };
        // Drop the levels that deletes left with a single page.
        while let Node::Internal(branch) = &mut node
            && branch.children.len() <= 1
        {
            (level, node) = match branch.children.pop() {
                None => (0, Node::Leaf(Run::default())),
                Some(Child::New(child)) => (level - 1, child),
                Some(Child::Kept { link, .. }) => return Ok(Changed::Kept(link.ptr)),
            };
        }
        Ok(Changed::New(level, node))
    }

    async fn page(&self, link: Link) -> Result<Page> {
        match self.pages.get(&link.ptr) {
            Some(page) => Ok(page.clone()),
            None => load_one(self.store, link).await,
        }
    }

    /// The page after the edits, or `None` if it stays as it is.
    fn rewrite<'s>(&'s self, link: Link, edits: &'s [Edit<'_>]) -> BoxFuture<'s, Result<Option<Node>>> {
        Box::pin(async move {
            let page = self.page(link).await?;
            if page.level() == 0 {
                return Ok(merge(page.entries(), edits).map(Node::Leaf));
            }
            let mut parts = split(&page, edits).into_iter().peekable();
            let mut children = Vec::with_capacity(page.len());
            let mut changed = false;
            for (i, child) in kept(&page)?.into_iter().enumerate() {
                let node = match (&child, parts.next_if(|(touched, _)| *touched == i)) {
                    (Child::Kept { link, .. }, Some((_, part))) => self.rewrite(*link, part).await?,
                    _ => None,
                };
                changed |= node.is_some();
                match node {
                    None => children.push(child),
                    Some(node) if node.is_empty() => {}
                    Some(node) => children.push(Child::New(node)),
                }
            }
            if changed { Ok(Some(self.join(children).await?)) } else { Ok(None) }
        })
    }

    /// The parent of `children` after merging every small new page with a sibling, and in turn the pages
    /// where two merged parents meet.
    fn join(&self, children: Vec<Child>) -> BoxFuture<'_, Result<Node>> {
        Box::pin(async move {
            let mut joined: Vec<Child> = Vec::with_capacity(children.len());
            for child in children {
                match joined.pop() {
                    Some(last) if last.is_small() || child.is_small() => {
                        let node = match (self.open(last).await?, self.open(child).await?) {
                            (Node::Leaf(mut left), Node::Leaf(mut right)) => {
                                left.bytes += right.bytes;
                                left.entries.append(&mut right.entries);
                                Node::Leaf(left)
                            }
                            (Node::Internal(mut left), Node::Internal(right)) => {
                                left.children.extend(right.children);
                                self.join(left.children).await?
                            }
                            _ => return Err(runtime("sibling tree pages have different levels")),
                        };
                        joined.push(Child::New(node));
                    }
                    last => joined.extend(last.into_iter().chain([child])),
                }
            }
            Ok(Node::Internal(Branch::new(joined)))
        })
    }

    async fn open(&self, child: Child) -> Result<Node> {
        let link = match child {
            Child::New(node) => return Ok(node),
            Child::Kept { link, .. } => link,
        };
        let page = self.page(link).await?;
        if page.level() > 0 {
            return Ok(Node::Internal(Branch::new(kept(&page)?)));
        }
        let mut run = Run::default();
        page.entries().into_iter().for_each(|entry| run.push(entry));
        Ok(Node::Leaf(run))
    }
}

fn kept(page: &Page) -> Result<Vec<Child>> {
    (0..page.len()).map(|i| Ok(Child::Kept { key: page.key(i), link: page.child(i)? })).collect()
}

/// Merge sorted edits into the entries of a leaf. `None` if they change nothing.
fn merge(old: Vec<Entry>, edits: &[Edit<'_>]) -> Option<Run> {
    let mut old = old.into_iter().peekable();
    let (mut run, mut changed) = (Run::default(), false);
    for (key, value) in edits {
        while let Some(entry) = old.next_if(|entry| entry.key < key) {
            run.push(entry);
        }
        let before = old.next_if(|entry| entry.key == key).map(|entry| entry.value);
        changed |= before.as_ref() != *value;
        if let Some(value) = value {
            run.push(Entry { key: Bytes::copy_from_slice(key), value: (*value).clone() });
        }
    }
    old.for_each(|entry| run.push(entry));
    changed.then_some(run)
}
