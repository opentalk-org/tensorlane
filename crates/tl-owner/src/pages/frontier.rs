use super::{Map, Page, Result, Transaction, Tree, load_page};

/// A radix frontier holds unresolved siblings and at most one expanded leaf.
pub struct Frontier(Map<String, (bool, String)>);

impl Frontier {
    pub fn new(tree: Tree) -> Self {
        let mut queue = Map::new();
        if !tree.0.is_empty() {
            queue.insert(String::new(), (true, tree.0));
        }
        Self(queue)
    }
    fn expand(&mut self, tx: &dyn Transaction, hash: &str) -> Result<()> {
        match load_page(tx, hash)? {
            Page::Leaf(entries) => self.0.extend(entries.into_iter().map(|(k, v)| (k, (false, v)))),
            Page::Branch(prefix, children) => {
                for (byte, t) in children {
                    self.0.insert(format!("{prefix}{}", byte as char), (true, t.0));
                }
            }
        }
        Ok(())
    }
    pub fn values(&mut self, tx: &dyn Transaction, limit: usize) -> Result<Vec<String>> {
        let mut out = Vec::new();
        while out.len() < limit {
            let Some((_, (page, hash))) = self.0.pop_first() else { break };
            if page {
                self.expand(tx, &hash)?;
            } else {
                out.push(hash);
            }
        }
        Ok(out)
    }
}

impl<S> crate::Owner<S> {
    /// Merge ordered radix frontiers. Prefixes sort before descendants, so a
    /// split or collapsed page on just one side cannot hide a shared child.
    /// No transaction spans the caller's potentially blocking send.
    pub fn differences(
        &self,
        [a, b]: [Tree; 2],
        mut emit: impl FnMut(String, [Option<String>; 2]) -> Result<()>,
    ) -> Result<()> {
        let mut sides = [Frontier::new(a), Frontier::new(b)];
        while let Some(key) = sides.iter().filter_map(|s| s.0.keys().next()).min().cloned() {
            let mut values = sides.each_mut().map(|s| s.0.remove(&key));
            if values[0] == values[1] {
                continue;
            }
            for (side, item) in sides.iter_mut().zip(&mut values) {
                if let Some((true, hash)) = item {
                    self.read(|tx, _| side.expand(tx, hash))?;
                    *item = None;
                }
            }
            if values.iter().any(Option::is_some) {
                emit(key, values.map(|v| v.map(|(_, h)| h)))?;
            }
        }
        Ok(())
    }
}
