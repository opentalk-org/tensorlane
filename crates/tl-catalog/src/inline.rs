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
        Self { domain: content.clone(), content, columns: vec![], rows, blocks }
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
}
