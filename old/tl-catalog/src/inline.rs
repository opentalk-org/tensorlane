//! One immutable source snapshot, independent of how its pages are stored.
use super::TableRoot;
use std::borrow::Cow;
use tl_core::{Hash, digest};
use tl_graph::NodeId;
use tl_work::ChunkVersion;

impl TableRoot {
    /// Logical block limit for a dense initial table.
    pub const BLOCK_ROWS: usize = 2048;

    pub fn inline(id: &NodeId, rows: u64) -> Self {
        let chunk = ChunkVersion { hash: id.0.clone(), rows, ..Default::default() };
        let content = snapshot_hash(id, &[chunk]);
        let blocks = rows.div_ceil(Self::BLOCK_ROWS as u64);
        Self {
            row_ids: None,
            domain: content.clone(),
            content,
            columns: vec![],
            rows,
            blocks,
            shape: Hash::new(),
        }
    }

    /// The root of an inline literal node, with one value digest per column.
    /// `domain` and `content` still follow the node (so row identities change
    /// whenever the literal changes), while `columns` depend only on each
    /// column's type and cells. A consumer's value key then ignores edits to
    /// columns it does not read (lang.md: "Editing an unused column leaves
    /// downstream results cached").
    pub fn literal(node: &tl_graph::OpNode) -> tl_core::Result<Self> {
        let tl_graph::OpKind::Input(tl_graph::InputSpec::Inline(rows)) = &node.kind else {
            return Err(tl_core::invalid("expected an inline literal"));
        };
        let schema = node.outputs.get("").ok_or_else(|| tl_core::invalid("literal without a table port"))?;
        if rows.iter().any(|row| row.len() != schema.len()) {
            return Err(tl_core::invalid("inline row width does not match schema"));
        }
        let mut root = Self::inline(&node.id, rows.len() as u64);
        root.shape = digest("literal-shape-v1", [rows.len().to_string()]);
        root.columns = schema
            .iter()
            .enumerate()
            .map(|(i, field)| {
                let head = [format!("{:?}", field.ty), field.key.to_string(), rows.len().to_string()];
                let cells = rows.iter().map(|row| row[i].clone());
                digest("literal-column-v1", head.into_iter().chain(cells))
            })
            .collect();
        Ok(root)
    }
}

fn snapshot_hash(id: &NodeId, chunks: &[ChunkVersion]) -> Hash {
    let start = std::iter::once(Cow::Borrowed(id.0.as_bytes()));
    let parts = chunks.iter().flat_map(|c| {
        [
            Cow::Borrowed(c.hash.as_bytes()),
            Cow::Owned(c.rows.to_le_bytes().to_vec()),
            Cow::Owned(c.writer.as_ref().map(|w| format!("writer:{w}").into_bytes()).unwrap_or_default()),
            Cow::Owned(digest("selection", [&c.selection]).into_bytes()),
            Cow::Borrowed(c.mask.as_ref().map_or("", |m| m.0.as_str()).as_bytes()),
            Cow::Borrowed(c.overlay.as_ref().map_or("", |o| o.mask.0.as_str()).as_bytes()),
            Cow::Borrowed(c.overlay.as_ref().map_or("", |o| o.delta.0.as_str()).as_bytes()),
        ]
    });
    digest("snapshot", start.chain(parts))
}

#[cfg(test)]
mod tests {
    use super::snapshot_hash;
    use tl_graph::LineageId;
    use tl_run::ArtifactId;
    use tl_work::ChunkVersion;
    #[test]
    fn snapshot_tracks_masks_and_order() {
        let id = LineageId("op".into());
        let mut chunks = vec![
            ChunkVersion { hash: "a".into(), ..Default::default() },
            ChunkVersion { hash: "b".into(), ..Default::default() },
        ];
        let h = snapshot_hash(&id, &chunks);
        chunks.reverse();
        assert_ne!(h, snapshot_hash(&id, &chunks));
        chunks.reverse();
        chunks[0].mask = Some(ArtifactId("deleted".into()));
        assert_ne!(h, snapshot_hash(&id, &chunks));
    }

    fn literal(cells: &[[&str; 2]], ty: tl_graph::TypeSpec) -> super::TableRoot {
        use tl_graph::{Field, InputSpec, OpKind, OpNode, PersistMode, TypeSpec};
        let rows: Vec<Vec<String>> =
            cells.iter().map(|r| r.iter().map(|c| c.to_string()).collect()).collect();
        let op_hash = tl_core::digest("rows", [serde_json::to_string(&rows).unwrap()]);
        let node = OpNode {
            id: tl_graph::lineage(&op_hash, &Default::default()),
            kind: OpKind::Input(InputSpec::Inline(rows.into())),
            inputs: Default::default(),
            actors: vec![],
            outputs: [(
                String::new(),
                vec![
                    Field { name: "a".into(), ty: TypeSpec::Int, key: false },
                    Field { name: "b".into(), ty, key: false },
                ],
            )]
            .into(),
            op_hash,
            persist: PersistMode::Stored,
            hints: Default::default(),
        };
        super::TableRoot::literal(&node).unwrap()
    }

    #[test]
    fn literal_columns_change_only_with_their_own_cells_and_type() {
        use tl_graph::TypeSpec::{Float, Int};
        let base = literal(&[["1", "10"], ["2", "20"]], Int);
        let edited_b = literal(&[["1", "10"], ["2", "21"]], Int);
        // The literal itself is a new node, so its rows get new identities...
        assert_ne!(base.domain, edited_b.domain);
        // ...but column `a`'s values, and so any value key over it, are unchanged.
        assert_eq!(base.columns[0], edited_b.columns[0]);
        assert_ne!(base.columns[1], edited_b.columns[1]);
        // The type, the row count and the order of cells are part of a column's value.
        assert_ne!(base.columns[1], literal(&[["1", "10"], ["2", "20"]], Float).columns[1]);
        assert_ne!(base.columns[0], literal(&[["2", "10"], ["1", "20"]], Int).columns[0]);
        assert_ne!(base.columns[0], literal(&[["1", "10"]], Int).columns[0]);
    }
}
