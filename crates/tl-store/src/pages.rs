//! Content-addressed radix pages. Keys are fixed-width hex per tree. A batch
//! descends each affected edge once and never loads unmodified siblings.
use crate::db::{Relation, Transaction, decode, encode};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use tl_core::{Error, Hash, Map, Result, digest, invalid};
const MAX_PAGE: usize = 64 * 1024;
type Entries = Map<String, String>;

pub(crate) fn save(tx: &dyn Transaction, value: &impl Serialize) -> Result<Hash> {
    let bytes = encode(value)?;
    if bytes.len() > MAX_PAGE {
        return Err(invalid("metadata page exceeds 64 KiB"));
    }
    let hash = digest("catalog-page-v1", [&bytes]);
    tx.save(Relation::Page, &hash, &bytes)?;
    Ok(hash)
}
pub(crate) fn load<T: DeserializeOwned>(tx: &dyn Transaction, key: &str) -> Result<T> {
    let bytes =
        tx.lookup(Relation::Page, key)?.ok_or_else(|| Error::VersionGone("missing metadata page".into()))?;
    if bytes.len() > MAX_PAGE || digest("catalog-page-v1", [&bytes]) != key {
        return Err(invalid("metadata page checksum mismatch"));
    }
    decode(&bytes)
}

#[derive(Default, Serialize, Deserialize, Clone, Debug)]
#[serde(transparent)]
pub(crate) struct Tree(pub String);
#[derive(Serialize, Deserialize)]
enum Page {
    Leaf(Entries),
    Branch(String, Map<u8, Tree>),
}
pub(crate) fn ordinal(i: u64) -> String {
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
    pub fn get(&self, tx: &dyn Transaction, key: &str) -> Result<Option<String>> {
        if self.0.is_empty() {
            return Ok(None);
        }
        let mut hash = self.0.clone();
        for _ in 0..=64 {
            match load(tx, &hash)? {
                Page::Leaf(mut values) => return Ok(values.remove(key)),
                Page::Branch(prefix, mut children) => {
                    if !key.starts_with(&prefix) {
                        return Ok(None);
                    }
                    let depth = prefix.len();
                    let Some(child) = children.remove(&slot(key, depth)?) else { return Ok(None) };
                    hash = child.0
                }
            }
        }
        Err(invalid("index depth exceeded"))
    }
    pub fn at(&self, tx: &dyn Transaction, index: u64) -> Result<String> {
        self.get(tx, &ordinal(index))?.ok_or_else(|| Error::VersionGone("missing ordinal".into()))
    }
    pub fn update(&mut self, tx: &dyn Transaction, values: Entries) -> Result<()> {
        if values.is_empty() {
            return Ok(());
        }
        *self = self.rewrite(tx, values, 0, false, false)?;
        Ok(())
    }
    pub fn update_blocks(&mut self, tx: &dyn Transaction, values: Entries) -> Result<()> {
        *self = self.rewrite(tx, values, 0, false, true)?;
        Ok(())
    }
    pub fn insert_unique(&mut self, tx: &dyn Transaction, values: Entries) -> Result<()> {
        if !values.is_empty() {
            *self = self.rewrite(tx, values, 0, true, false)?
        }
        Ok(())
    }
    fn rewrite(
        &self,
        tx: &dyn Transaction,
        mut entries: Entries,
        depth: usize,
        unique: bool,
        tracked: bool,
    ) -> Result<Self> {
        if depth > 64 {
            return Err(invalid("index depth exceeded"));
        }
        let old = if self.0.is_empty() { Page::Leaf(Entries::new()) } else { load(tx, &self.0)? };
        let (old_prefix, mut children) = match old {
            Page::Branch(prefix, children) => (Some(prefix), children),
            Page::Leaf(mut prior) => {
                if unique && entries.keys().any(|k| prior.get(k).is_some_and(|v| !v.is_empty())) {
                    return Err(invalid("duplicate primary key"));
                }
                prior.append(&mut entries);
                if prior.len() <= 128 {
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
    pub fn visit(&self, tx: &dyn Transaction, work: &mut impl FnMut(&str, &str) -> Result<()>) -> Result<()> {
        if self.0.is_empty() {
            return Ok(());
        }
        match load(tx, &self.0)? {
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
#[path = "tests/pages.rs"]
mod tests;

fn store(tx: &dyn Transaction, page: Page, tracked: bool) -> Result<Tree> {
    let hash = save(tx, &page)?;
    if tracked {
        let children: Vec<_> = match &page {
            Page::Leaf(entries) => entries.values().map(String::as_str).collect(),
            Page::Branch(_, children) => children.values().map(|t| t.0.as_str()).collect(),
        };
        tx.attach(&hash, &children)?;
    }
    Ok(Tree(hash))
}
