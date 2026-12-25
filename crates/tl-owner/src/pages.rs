//! Content-addressed radix pages. Keys are fixed-width hex per tree. A batch
//! descends each affected edge once and never loads unmodified siblings.
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tl_core::{Error, Hash, Map, Result, digest, invalid};
use tl_db::{Relation, Transaction, decode, encode};
pub const LOOKUP_BATCH: usize = 2048;
pub const MAX_PAGE: usize = 64 * 1024;
const LEAF_CAPACITY: usize = 128;
type Entries = Map<String, String>;

pub fn save_page(tx: &dyn Transaction, value: &impl Serialize) -> Result<Hash> {
    save_page_bytes(tx, &encode(value)?)
}
pub fn save_page_bytes(tx: &dyn Transaction, bytes: &[u8]) -> Result<Hash> {
    insert(tx, bytes).map(|(key, _)| key)
}
pub fn page_address(bytes: &[u8]) -> Hash {
    digest("catalog-page-v1", [bytes])
}
fn insert(tx: &dyn Transaction, bytes: &[u8]) -> Result<(Hash, bool)> {
    if bytes.len() > MAX_PAGE {
        return Err(invalid("metadata page exceeds 64 KiB"));
    }
    let hash = page_address(bytes);
    // A conflicting address may refer to a damaged page. Check its
    // contents before allowing a new reference to it in this transaction.
    let inserted = tx.save(Relation::Page, &hash, bytes)?;
    if !inserted && tx.lookup(Relation::Page, &hash)?.as_deref() != Some(bytes) {
        return Err(invalid("metadata page checksum mismatch"));
    }
    Ok((hash, inserted))
}
pub fn load_page<T: DeserializeOwned>(tx: &dyn Transaction, key: &str) -> Result<T> {
    decode(&load_page_bytes(tx, key)?)
}
pub fn load_page_bytes(tx: &dyn Transaction, key: &str) -> Result<Vec<u8>> {
    let bytes =
        tx.lookup(Relation::Page, key)?.ok_or_else(|| Error::VersionGone("missing metadata page".into()))?;
    if bytes.len() > MAX_PAGE || page_address(&bytes) != key {
        return Err(invalid("metadata page checksum mismatch"));
    }
    Ok(bytes)
}

pub const MAX_RECORD: usize = 16 * MAX_PAGE;

/// Blocks and manifest records are JSON objects. A page directory is
/// an array of page hashes. Keep the common case in a single page.
pub fn save_record(tx: &dyn Transaction, bytes: &[u8]) -> Result<Hash> {
    insert_record(tx, bytes).map(|(key, _)| key)
}
pub fn insert_record(tx: &dyn Transaction, bytes: &[u8]) -> Result<(Hash, bool)> {
    if bytes.len() <= MAX_PAGE {
        return insert(tx, bytes);
    }
    if bytes.len() > MAX_RECORD {
        return Err(invalid("metadata exceeds catalog record limit"));
    }
    let parts = bytes.chunks(MAX_PAGE).map(|part| save_page_bytes(tx, part)).collect::<Result<Vec<_>>>()?;
    insert(tx, &encode(&parts)?)
}

pub fn load_record<T: DeserializeOwned>(tx: &dyn Transaction, key: &str) -> Result<T> {
    let directory = load_page_bytes(tx, key)?;
    if directory.first() != Some(&b'[') {
        return decode(&directory);
    }
    let parts: Vec<Hash> = decode(&directory)?;
    if parts.is_empty() || parts.len() > MAX_RECORD / MAX_PAGE {
        return Err(invalid("invalid metadata page count"));
    }
    let mut bytes = Vec::with_capacity(MAX_PAGE * parts.len());
    for part in parts {
        bytes.extend_from_slice(&load_page_bytes(tx, &part)?);
    }
    decode(&bytes)
}

#[derive(Default, Serialize, Deserialize, Clone, Debug)]
#[serde(transparent)]
pub struct Tree(pub String);
#[derive(Serialize, Deserialize)]
pub(crate) enum Page {
    Leaf(Entries),
    Branch(String, Map<u8, Tree>),
}
pub fn ordinal_key(i: u64) -> String {
    format!("{i:016x}")
}
fn slot(key: &str, depth: usize) -> Result<u8> {
    key.as_bytes()
        .get(depth)
        .copied()
        .filter(u8::is_ascii_hexdigit)
        .ok_or_else(|| invalid("invalid index key"))
}
impl Tree {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn get(&self, tx: &dyn Transaction, key: &str) -> Result<Option<String>> {
        let mut value = None;
        self.lookup(tx, &mut [(key, &mut value)], 0)?;
        Ok(value)
    }
    pub fn get_many(&self, tx: &dyn Transaction, keys: &[String]) -> Result<Vec<Option<String>>> {
        if keys.len() > LOOKUP_BATCH {
            return Err(invalid("index lookup batch too large"));
        }
        let mut values = vec![None; keys.len()];
        // Sort references to the original output slots. Every child gets
        // one contiguous slice, even for repeated and out-of-order keys.
        let mut sorted: Vec<_> = keys.iter().map(String::as_str).zip(&mut values).collect();
        sorted.sort_unstable_by_key(|(key, _)| *key);
        self.lookup(tx, &mut sorted, 0)?;
        Ok(values)
    }
    fn lookup(
        &self,
        tx: &dyn Transaction,
        keys: &mut [(&str, &mut Option<String>)],
        depth: usize,
    ) -> Result<()> {
        if keys.is_empty() || (depth == 0 && self.0.is_empty()) {
            return Ok(());
        }
        if depth > 64 {
            return Err(invalid("index depth exceeded"));
        }
        match load_page(tx, &self.0)? {
            Page::Leaf(mut entries) => {
                for group in keys.chunk_by_mut(|a, b| a.0 == b.0) {
                    let (first, duplicates) = group.split_first_mut().unwrap();
                    *first.1 = entries.remove(first.0);
                    for (_, out) in duplicates {
                        **out = first.1.clone();
                    }
                }
            }
            Page::Branch(prefix, children) => {
                let start = keys.partition_point(|(k, _)| *k < prefix.as_str());
                let keys = &mut keys[start..];
                let end = keys.partition_point(|(k, _)| k.starts_with(&prefix));
                let digit = |key: &str| key.as_bytes().get(prefix.len()).copied();
                for group in keys[..end].chunk_by_mut(|a, b| digit(a.0) == digit(b.0)) {
                    if let Some(child) = children.get(&slot(group[0].0, prefix.len())?) {
                        child.lookup(tx, group, depth + 1)?;
                    }
                }
            }
        }
        Ok(())
    }
    pub fn at(&self, tx: &dyn Transaction, index: u64) -> Result<String> {
        self.get(tx, &ordinal_key(index))?.ok_or_else(|| Error::VersionGone("missing ordinal".into()))
    }
    pub fn update(&mut self, tx: &dyn Transaction, values: Entries) -> Result<()> {
        if values.is_empty() {
            return Ok(());
        }
        *self = self.rewrite(tx, values, 0, false, Links::None)?;
        Ok(())
    }
    pub fn update_history(&mut self, tx: &dyn Transaction, values: Entries) -> Result<()> {
        if !values.is_empty() {
            *self = self.rewrite(tx, values, 0, false, Links::History)?;
        }
        Ok(())
    }
    pub fn update_blocks(&mut self, tx: &dyn Transaction, values: Entries) -> Result<()> {
        if !values.is_empty() {
            *self = self.rewrite(tx, values, 0, false, Links::Required)?;
        }
        Ok(())
    }
    pub fn insert_unique(&mut self, tx: &dyn Transaction, values: Entries) -> Result<()> {
        if !values.is_empty() {
            *self = self.rewrite(tx, values, 0, true, Links::None)?
        }
        Ok(())
    }
    fn rewrite(
        &self,
        tx: &dyn Transaction,
        mut entries: Entries,
        depth: usize,
        unique: bool,
        tracked: Links,
    ) -> Result<Self> {
        if depth > 64 {
            return Err(invalid("index depth exceeded"));
        }
        let old = if self.0.is_empty() { Page::Leaf(Entries::new()) } else { load_page(tx, &self.0)? };
        let (old_prefix, mut children) = match old {
            Page::Branch(prefix, children) => (Some(prefix), children),
            Page::Leaf(mut prior) => {
                if unique && entries.keys().any(|k| prior.get(k).is_some_and(|v| !v.is_empty())) {
                    return Err(invalid("duplicate primary key"));
                }
                prior.append(&mut entries);
                if prior.len() <= LEAF_CAPACITY {
                    return store(tx, Page::Leaf(prior), tracked);
                }
                entries = prior;
                (None, Map::new())
            }
        };
        // Include the previous branch prefix. An append across a power
        // of sixteen may create a new parent above the entire old tree.
        let first = entries.first_key_value().unwrap().0;
        let last = entries.last_key_value().unwrap().0;
        let common = |other: &String| first.bytes().zip(other.bytes()).take_while(|(a, b)| a == b).count();
        let split = common(last).min(old_prefix.as_ref().map_or(64, common));
        if split < depth || !first.is_ascii() {
            return Err(invalid("invalid index prefix"));
        }
        let prefix = first[..split].to_owned();
        if let Some(old) = old_prefix
            && split < old.len()
        {
            children = Map::from([(slot(&old, split)?, self.clone())]);
        }
        let mut groups = Map::<u8, Entries>::new();
        for (key, value) in entries {
            groups.entry(slot(&key, split)?).or_default().insert(key, value);
        }
        for (i, group) in groups {
            let child = children.entry(i).or_default();
            *child = child.rewrite(tx, group, split + 1, unique, tracked)?;
        }
        store(tx, Page::Branch(prefix, children), tracked)
    }
    /// Drop a nonempty suffix of a dense ordinal tree. Check its old extent,
    /// then rebuild just the path to the first removed key. Unchanged
    /// subtrees stay shared with the historical revision.
    pub fn trim_ordinals(
        &mut self,
        tx: &dyn Transaction,
        suffix: std::ops::Range<u64>,
        blocks: bool,
    ) -> Result<()> {
        if suffix.is_empty()
            || !matches!(
                self.get_many(tx, &[ordinal_key(suffix.end - 1), ordinal_key(suffix.end)])?.as_slice(),
                [Some(_), None]
            )
        {
            return Err(Error::PlanStale);
        }
        let links = if blocks { Links::Required } else { Links::None };
        *self = self.remove_tail(tx, &ordinal_key(suffix.start), links, 0)?;
        Ok(())
    }

    fn remove_tail(&self, tx: &dyn Transaction, key: &str, links: Links, depth: usize) -> Result<Self> {
        match load_page(tx, &self.0)? {
            Page::Leaf(mut entries) => {
                if entries.split_off(key).first_key_value().is_none_or(|(first, _)| first != key) {
                    return Err(Error::PlanStale);
                }
                if entries.is_empty() { Ok(Self::default()) } else { store(tx, Page::Leaf(entries), links) }
            }
            Page::Branch(prefix, mut children) => {
                if prefix.len() < depth || !key.starts_with(&prefix) {
                    return Err(Error::PlanStale);
                }
                let digit = slot(key, prefix.len())?;
                let branch = children.split_off(&digit).remove(&digit).ok_or(Error::PlanStale)?;
                let tail = branch.remove_tail(tx, key, links, prefix.len() + 1)?;
                if !tail.0.is_empty() {
                    children.insert(digit, tail);
                }
                if children.is_empty() {
                    return Ok(Self::default());
                }
                if children.len() == 1 {
                    return Ok(children.pop_last().unwrap().1);
                }
                // A subtree over dense ordinals starts at suffix zero. The
                // suffix of its first removed key counts its remaining keys.
                let count = u64::from_str_radix(&key[prefix.len()..], 16).map_err(|_| Error::PlanStale)?;
                if count <= LEAF_CAPACITY as u64 {
                    let mut entries = Entries::new();
                    for tree in children.values() {
                        let Page::Leaf(group) = load_page(tx, &tree.0)? else {
                            return Err(Error::PlanStale);
                        };
                        entries.extend(group);
                    }
                    if entries.len() as u64 != count {
                        return Err(Error::PlanStale);
                    }
                    return store(tx, Page::Leaf(entries), links);
                }
                store(tx, Page::Branch(prefix, children), links)
            }
        }
    }

    pub fn visit(&self, tx: &dyn Transaction, work: &mut impl FnMut(&str, &str) -> Result<()>) -> Result<()> {
        if self.0.is_empty() {
            return Ok(());
        }
        match load_page(tx, &self.0)? {
            Page::Leaf(entries) => {
                for (k, v) in entries {
                    work(&k, &v)?
                }
            }
            Page::Branch(_, children) => {
                for child in children.values() {
                    child.visit(tx, work)?
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "tests/ordinal.rs"]
mod ordinal_tests;
#[cfg(test)]
#[path = "tests/pages.rs"]
mod tests;

#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Links {
    None,
    Required,
    History,
}

pub(crate) fn store(tx: &dyn Transaction, page: Page, tracked: Links) -> Result<Tree> {
    let (hash, inserted) = insert(tx, &encode(&page)?)?;
    if tracked == Links::Required || (inserted && tracked == Links::History) {
        let children: Vec<_> = match &page {
            Page::Leaf(entries) => entries.values().map(String::as_str).collect(),
            Page::Branch(_, children) => children.values().map(|t| t.0.as_str()).collect(),
        };
        if tracked == Links::Required {
            tx.attach(&hash, &children)?;
        } else {
            crate::links::link_history(tx, &hash, &children)?;
        }
    }
    Ok(Tree(hash))
}

pub(crate) mod frontier;
