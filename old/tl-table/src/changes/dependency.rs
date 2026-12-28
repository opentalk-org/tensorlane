//! Preserve the authenticated _id stream from a complete upstream result.
//! The offline SQL copy keeps its two explicit system fields. A dependency
//! projection instead shares just the value columns and stores the original
//! identities in the ordinary contiguous identity index.
use crate::{changes::Table, identity::Children};
use arrow_array::{Int64Array, RecordBatch, StringArray};
use tl_core::{Error, Map, Result};
use tl_db::{Relation::Authority, Transaction};
use tl_graph::{LineageId, Schema};
use tl_owner::Owner;

const EXPLICIT: &str = "offline-projection-v1";

/// A page that a gap leaves half empty costs 32 KiB. Allow 512 MiB of them,
/// or 512 bytes for each row.
fn padding(rows: u64) -> u64 {
    (16 << 10) + rows / 64
}

impl Table {
    /// Predict the downloaded projection from the existing column trees.
    pub fn dependency_root(mut self) -> Result<Option<(crate::changes::TableRoot, Option<String>)>> {
        if self.root.rows != self.next_id {
            return Ok(None);
        }
        let namespace = if self.identities.is_none() {
            Some(self.namespace.0.clone())
        } else {
            self.namespace = LineageId(EXPLICIT.into());
            None
        };
        self.identify(None)?;
        Ok(Some((self.root, namespace)))
    }
}

impl Table {
    /// The same rows as part of the domain that they share with other results
    /// upstream. Copies of single tables each start a domain of their own.
    /// The rows of a filter are some of those of `domain`.
    /// Only a complete copy can be `stored`, a predicted one has no holes.
    pub fn joined(
        stored: Option<(&dyn Transaction, Self)>,
        root: &crate::changes::TableRoot,
        domain: &crate::changes::TableRoot,
    ) -> Result<crate::changes::TableRoot> {
        if let Some((tx, mut table)) = stored {
            if root.shape == domain.shape && root.blocks == domain.blocks {
                return table.save(tx, Some(domain));
            }
            // Copies keep the positions, which alone say which rows these are.
            let source = Self::open(tx, &domain.content)?;
            table.namespace = source.namespace;
            table.identities = source.identities;
            table.next_id = source.next_id;
            return table.save(tx, None);
        }
        let mut root = crate::changes::TableRoot { domain: domain.domain.clone(), ..root.clone() };
        root.content =
            tl_core::digest("logical-table", [tl_db::encode(&(&root.domain, &root.columns, root.rows))?]);
        Ok(root)
    }

    /// The output of one operation within an upstream table that shows it
    /// among others, renamed or in another order: `columns` are its positions
    /// here. The output of a derived column belongs to the rows of `parent`.
    pub fn output<S>(
        self,
        store: &Owner<S>,
        schema: &Schema,
        columns: &[usize],
        parent: Option<&crate::changes::TableRoot>,
    ) -> Result<crate::changes::TableRoot> {
        let parent = parent.filter(|p| p.rows == self.root.rows && p.blocks == self.root.blocks);
        let source = self;
        // The rows of `parent` keep their IDs here, by which a filter of the
        // same table finds them.
        let rows = match parent {
            Some(parent) => store.read(|tx, _| Self::open(tx, &parent.content))?,
            None => source.clone(),
        };
        let mut out = Self::new(&rows.namespace, schema)?;
        out.identities.clone_from(&rows.identities);
        if schema.iter().any(|field| field.key) {
            out.keys.clone_from(&source.keys);
        }
        let moved: Map<usize, usize> = columns.iter().enumerate().map(|(to, &from)| (from, to)).collect();
        while out.root.blocks < source.root.blocks {
            let last = (out.root.blocks + 64).min(source.root.blocks);
            store.write(|tx, _| {
                let mut blocks = Vec::new();
                for i in out.root.blocks..last {
                    let mut block = source.block(tx, i)?;
                    block.columns = columns.iter().map(|&from| block.columns[from].clone()).collect();
                    block.slices = std::mem::take(&mut block.slices)
                        .into_iter()
                        .filter_map(|(from, slices)| Some((*moved.get(&from)?, slices)))
                        .collect();
                    block.bounds = std::mem::take(&mut block.bounds)
                        .into_iter()
                        .filter_map(|mut bounds| {
                            bounds.0 = *moved.get(&bounds.0)?;
                            Some(bounds)
                        })
                        .collect();
                    blocks.push(block);
                }
                out.replace_blocks(tx, out.root.blocks, &blocks)
            })?;
            out.root.blocks = last;
        }
        out.root.rows = source.root.rows;
        out.next_id = rows.next_id;
        out.inline_rows =
            source.inline_rows.iter().filter_map(|(from, n)| Some((*moved.get(from)?, *n))).collect();
        store.write(|tx, _| out.save(tx, parent))
    }
}

pub struct Projection {
    table: Table,
    ids: Children,
    extra_pages: u64,
}

impl Projection {
    pub fn new(copy: &Table, derived: Option<String>) -> Result<Self> {
        let n = copy.schema.len().checked_sub(2).ok_or(Error::PlanStale)?;
        if copy.schema[n].name != "_pos" || copy.schema[n + 1].name != "_id" {
            return Err(Error::PlanStale);
        }
        let namespace = LineageId(derived.unwrap_or_else(|| EXPLICIT.into()));
        Ok(Self {
            table: Table::new(&namespace, &copy.schema[..n].to_vec())?,
            ids: Children::new(&namespace),
            extra_pages: 0,
        })
    }

    pub fn append<S>(&mut self, store: &Owner<S>, copy: &Table, batch: &RecordBatch) -> Result<bool> {
        let n = self.table.schema.len();
        let pos = batch.column(n).as_any().downcast_ref::<Int64Array>().ok_or(Error::PlanStale)?;
        let values = batch.column(n + 1).as_any().downcast_ref::<StringArray>().ok_or(Error::PlanStale)?;
        let mut bytes = Vec::with_capacity(batch.num_rows().min(4096) * 16);
        let mut next = self.table.next_id;
        let mut positions = Vec::with_capacity(batch.num_rows());
        for (position, id) in pos.iter().zip(values.iter()) {
            let Some(position) = position.and_then(|v| u64::try_from(v).ok()) else {
                return Ok(false);
            };
            if position < next {
                return Ok(false);
            }
            if self.table.namespace.0 != EXPLICIT && position != next {
                return Err(Error::PlanStale);
            }
            if position != next {
                let width = crate::table::BLOCK_ROWS as u64;
                // Bound page amplification independently of the size of a gap.
                if position / width != next / width {
                    self.extra_pages += 1;
                    if self.extra_pages > padding(copy.root.rows) {
                        return Ok(false);
                    }
                }
                self.ids.copy(store, &bytes)?;
                bytes.clear();
                self.ids.seek(store, position)?;
            }
            positions.push(position);
            next = position + 1;
            let text = id.filter(|s| s.len() == 32 && s.is_ascii()).ok_or(Error::PlanStale)?;
            for i in (0..32).step_by(2) {
                bytes.push(u8::from_str_radix(&text[i..i + 2], 16).map_err(|_| Error::PlanStale)?);
            }
            if self.table.namespace.0 == EXPLICIT && bytes.len() == 4096 * 16 {
                self.ids.copy(store, &bytes)?;
                bytes.clear();
            }
        }
        if self.table.namespace.0 == EXPLICIT {
            self.ids.copy(store, &bytes)?;
        } else if tl_columns::dense_ids(&self.table.namespace, &positions).as_flattened() != bytes {
            return Err(Error::PlanStale);
        }
        let mut page = positions.as_slice();
        let t = &mut self.table;
        while t.root.blocks < copy.root.blocks {
            let last = (t.root.blocks + 64).min(copy.root.blocks);
            store.write(|tx, _| {
                let mut blocks = Vec::new();
                for i in t.root.blocks..last {
                    let mut block = copy.block(tx, i)?;
                    block.columns.truncate(n);
                    block.bounds.truncate(n);
                    let (live, rest) = page.split_at_checked(block.rows as usize).ok_or(Error::PlanStale)?;
                    block.set_ids(tx, live)?;
                    page = rest;
                    blocks.push(block);
                }
                t.replace_blocks(tx, t.root.blocks, &blocks)
            })?;
            t.root.blocks = last;
        }
        if !page.is_empty() {
            return Err(Error::PlanStale);
        }
        t.next_id = next;
        Ok(true)
    }

    pub fn finish(mut self, tx: &dyn Transaction, copy: &Table) -> Result<()> {
        if self.table.namespace.0 == EXPLICIT {
            self.ids.finish(tx, &mut self.table)?;
        }
        self.table.root.rows = copy.root.rows;
        self.table.keys.clone_from(&copy.keys);
        self.table.inline_rows.clone_from(&copy.inline_rows);
        let root = self.table.save(tx, None)?;
        tx.put(Authority, &format!("dependency/table/{}", copy.root.content), &root.content)
    }
}
