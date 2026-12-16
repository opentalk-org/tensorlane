use crate::planning::snapshot_hash;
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
