//! An extended table reads several sources with identical block membership.
//! Every part must hold the same block indices of each source, or the SQL
//! reader would zip rows from different blocks.
use crate::remote::*;

impl IssuedGrants {
    /// Allow row ranges, or key ranges for a single key, over all `sources`
    /// of one aligned binding (an extended table or a projected view). Returns false and leaves the grant unsplit
    /// unless every source holds the same granted block shapes.
    pub fn allow_aligned_ranges(&mut self, root: Hash, keys: Map<Hash, usize>, sources: Vec<Hash>) -> bool {
        let Some(first) = self.reads.blocks.get(&root) else { return false };
        let lockstep = sources.iter().all(|source| {
            self.reads.blocks.get(source).is_some_and(|pages| {
                pages.len() == first.len() && pages.iter().zip(first).all(|(a, b)| a.rows == b.rows)
            })
        });
        if !self.reads.metadata.is_empty()
            || self.reads.budget.is_some()
            || sources.is_empty()
            || !sources.contains(&root)
            || self.reads.blocks.len() != sources.len()
            || keys.len() > 1
            || keys.keys().any(|key| !sources.contains(key))
            || !lockstep
        {
            return false;
        }
        self.partition_root = Some(root);
        self.keys = keys;
        self.aligned = sources;
        true
    }

    /// Partition the deciding source, then give every other source the
    /// blocks at the same indices, in the same order.
    pub(super) fn aligned_parts(&self, capacity: usize) -> Option<Vec<QueryGrants>> {
        let (decisive, assigned) = match self.keys.iter().next() {
            Some((key, &column)) => {
                let only = QueryGrants::new(Map::from([(key.clone(), self.reads.blocks.get(key)?.clone())]));
                let parts = split_key_ranges(&only, &Map::from([(key.clone(), column)]), false, capacity)?;
                let starts: Vec<Vec<u64>> =
                    parts.iter().map(|p| p.blocks[key].iter().map(|b| b.start).collect()).collect();
                (key, starts)
            }
            None => {
                let root = self.partition_root.as_ref()?;
                let pages = self.reads.blocks.get(root)?;
                let n = capacity.min(pages.len());
                if n < 2 {
                    return None;
                }
                let starts = (0..n)
                    .map(|i| {
                        pages[i * pages.len() / n..(i + 1) * pages.len() / n]
                            .iter()
                            .map(|b| b.start)
                            .collect()
                    })
                    .collect();
                (root, starts)
            }
        };
        // Block starts are unique within the deciding source.
        let pages = self.reads.blocks.get(decisive)?;
        let mut part_of = Map::new();
        for (part, starts) in assigned.iter().enumerate() {
            for start in starts {
                part_of.insert(*start, part);
            }
        }
        let owners = pages.iter().map(|b| part_of.get(&b.start).copied()).collect::<Option<Vec<usize>>>()?;
        let count = assigned.len();
        let mut parts: Vec<QueryGrants> = (0..count)
            .map(|i| {
                let blocks = self.aligned.iter().map(|root| (root.clone(), Vec::new())).collect();
                let mut part = QueryGrants::new(blocks);
                part.range = Some((i, count));
                part
            })
            .collect();
        for root in &self.aligned {
            for (page, &owner) in self.reads.blocks.get(root)?.iter().zip(&owners) {
                parts[owner].blocks.get_mut(root)?.push(page.clone());
            }
        }
        Some(parts)
    }
}

#[cfg(test)]
mod tests {
    use crate::remote::*;

    fn page(start: u64, key: Option<(i64, i64)>) -> GrantBlock {
        GrantBlock {
            ranges: key.map(|k| Map::from([(0, k)])).unwrap_or_default(),
            fixed: true,
            start,
            rows: 2048,
            width: 1,
            namespace: tl_graph::LineageId("n".into()),
            positions: None,
            ids: None,
            omitted: false,
            columns: Map::new(),
            slices: Map::new(),
        }
    }

    fn grants() -> IssuedGrants {
        let mut grants = IssuedGrants::default();
        // The extension's own block starts differ; only indices align.
        grants.reads.blocks.insert("base".into(), (0..6).map(|i| page(i * 2048, None)).collect());
        let keys = [(50, 59), (0, 9), (10, 19), (60, 69), (20, 29), (40, 49)];
        grants
            .reads
            .blocks
            .insert("ext".into(), keys.iter().enumerate().map(|(i, k)| page(i as u64, Some(*k))).collect());
        grants
    }

    fn indices(part: &QueryGrants, root: &str) -> Vec<u64> {
        part.blocks[root].iter().map(|b| b.start).collect()
    }

    #[test]
    fn every_source_receives_the_same_block_indices() {
        let sources = vec!["base".to_string(), "ext".to_string()];
        let mut rows = grants();
        assert!(rows.allow_aligned_ranges("base".into(), Map::new(), sources.clone()));
        let parts = rows.partitions(3).unwrap();
        assert_eq!(parts.len(), 3);
        for (i, part) in parts.iter().enumerate() {
            assert_eq!(part.blocks.len(), 2, "an extension is never broadcast");
            let base: Vec<u64> = indices(part, "base").iter().map(|s| s / 2048).collect();
            assert_eq!(base, indices(part, "ext"));
            assert_eq!(base, [2 * i as u64, 2 * i as u64 + 1]);
        }

        // Key intervals come from the extension and drag the base blocks along.
        let mut keyed = grants();
        assert!(keyed.allow_aligned_ranges("base".into(), Map::from([("ext".into(), 0)]), sources.clone()));
        let parts = keyed.partitions(2).unwrap();
        let mut seen = 0;
        for part in &parts {
            let base: Vec<u64> = indices(part, "base").iter().map(|s| s / 2048).collect();
            assert_eq!(base, indices(part, "ext"));
            seen += base.len();
        }
        assert_eq!(seen, 6);
        let high: Vec<_> = parts[1].blocks["ext"].iter().map(|b| b.ranges[&0].0).collect();
        assert!(high.iter().all(|&lo| lo >= 40), "{high:?}");

        // Divergent shapes or a foreign key root never split.
        let mut uneven = grants();
        uneven.reads.blocks.get_mut("ext").unwrap()[3].rows = 7;
        assert!(!uneven.allow_aligned_ranges("base".into(), Map::new(), sources.clone()));
        assert!(uneven.partitions(3).is_none());
        // A projected view aligns one source and still splits by rows.
        let mut view = grants();
        view.reads.blocks.remove("ext");
        assert!(view.allow_aligned_ranges("base".into(), Map::new(), vec!["base".into()]));
        assert_eq!(view.partitions(3).unwrap().iter().map(|p| p.blocks["base"].len()).sum::<usize>(), 6);
        let mut foreign = grants();
        assert!(!foreign.allow_aligned_ranges("base".into(), Map::from([("x".into(), 0)]), sources));
    }
}
