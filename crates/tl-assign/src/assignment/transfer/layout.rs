//! Reconstruct the physical indexes from approved metadata. The content
//! root commits to logical columns, membership, allocation and alignment.
use tl_catalog::TableRoot;
use tl_core::{Error, Hash, Map, Result, invalid};
use tl_db::Transaction;
use tl_graph::{InputSpec, LineageId, OpKind, OpNode};
use tl_owner::payload_location;
use tl_pack::Location;
use tl_run::SourceTable;
use tl_table::{Block, Table};

pub(super) fn export(
    tx: &dyn Transaction,
    root: Hash,
    locations: &mut Vec<Location>,
    linked: &mut Vec<Hash>,
) -> Result<(SourceTable, u64)> {
    let mut pack = SourceTable { root, ..Default::default() };
    let t = Table::open(tx, &pack.root)?;
    pack.namespace = t.namespace.0.clone();
    if t.root.row_ids.is_some() || t.root.domain == TableRoot::inline(&t.namespace, t.root.rows).domain {
        pack.alignment = Some(t.root.domain.clone());
    }
    if t.identities.is_some() {
        if t.next_id > 8192 {
            return Err(invalid("source identity pages exceed transfer budget"));
        }
        let positions = (0..t.next_id).collect::<Vec<_>>();
        pack.identities = Some(tl_table::read_ids(tx, &t, &positions)?);
    }
    if (t.next_id != t.root.rows && t.root.rows > 8192)
        || t.root.blocks > 64
        || t.schema.len().saturating_mul(t.root.blocks as usize) > 256
    {
        return Err(invalid("unsupported source layout or transfer size"));
    }
    pack.inline_rows = t.inline_rows.clone();
    pack.next_id = t.next_id;
    pack.positions = (t.next_id != t.root.rows).then(Vec::new);
    t.keys.visit(tx, &mut |key, pos| {
        if pos.is_empty() {
            return Ok(());
        }
        if pack.keys.len() == 8192 {
            return Err(invalid("source key index exceeds push budget"));
        }
        pack.keys.insert(key.to_owned(), pos.to_owned());
        Ok(())
    })?;
    let mut next = 0;
    for index in 0..t.root.blocks {
        let block = t.block(tx, index)?;
        if (pack.positions.is_none() && (block.start != next || block.ids.is_some()))
            || !block.slices.is_empty()
            || block.columns.len() != t.schema.len()
        {
            return Err(invalid("unsupported source block layout"));
        }
        next += block.rows;
        pack.blocks.push(block.rows);
        if let Some(ids) = &mut pack.positions {
            ids.extend(block.row_ids(tx)?);
        }
        if block.rows == 0 {
            continue;
        }
        for (field, id) in t.schema.iter().zip(block.columns) {
            if field.ty.holds_descriptors() {
                linked.push(id.0.clone())
            }
            let loc = payload_location(tx, &id)?;
            pack.columns.push((id, loc.len, loc.checksum.clone()));
            locations.push(loc);
        }
    }

    let len = crate::assignment::transfer::validate(&t.schema, &pack)?;
    Ok((pack, len))
}

pub(super) fn restore(
    tx: &dyn Transaction,
    node: &OpNode,
    port: &str,
    part: &SourceTable,
) -> Result<TableRoot> {
    let schema = &node.outputs[port];
    let mut table = Table::new(&LineageId(part.namespace.clone()), schema)?;
    if let Some(ids) = &part.identities {
        let mut tree = tl_owner::Tree::default();
        let mut pages = Map::new();
        for (i, page) in ids.chunks(tl_table::BLOCK_ROWS).enumerate() {
            let key = tl_owner::save_page_bytes(tx, page.as_flattened())?;
            pages.insert(tl_owner::ordinal_key(i as u64), key);
        }
        tree.update(tx, pages)?;
        table.identities = Some(tree);
    }
    let mut blocks = Vec::with_capacity(part.blocks.len());
    let mut columns = part.columns.chunks_exact(schema.len());
    for &rows in &part.blocks {
        let columns = if rows == 0 {
            vec![tl_run::ArtifactId::default(); schema.len()]
        } else {
            columns.next().ok_or(Error::PlanStale)?.iter().map(|(id, ..)| id.clone()).collect()
        };
        let start = table.root.rows;
        let mut block = Block { start, rows, columns, ..Default::default() };
        if let Some(ids) = &part.positions {
            block.set_ids(tx, &ids[start as usize..(start + rows) as usize])?;
        }
        blocks.push(block);
        table.root.rows += rows;
        table.root.blocks += 1;
    }
    table.replace_blocks(tx, 0, &blocks)?;
    table.next_id = part.next_id;
    table.keys.insert_unique(tx, part.keys.clone())?;
    table.inline_rows = part.inline_rows.clone();
    if let OpKind::Input(InputSpec::Inline(_)) = &node.kind {
        let literal = TableRoot::literal(node)?;
        if table.root.blocks != literal.blocks || table.root.rows != literal.rows {
            return Err(Error::PlanStale);
        }
        table.root = literal;
    } else {
        if let Some(domain) = &part.alignment
            && table.identities.is_none()
            && *domain != TableRoot::inline(&table.namespace, table.root.rows).domain
        {
            return Err(Error::PlanStale);
        }
        table.identify(part.alignment.as_ref())?;
    }
    let root = table.save_root(tx)?;
    if root.content != part.root {
        return Err(invalid("source root differs from transferred data"));
    }

    Ok(root)
}
