use tl_catalog::CommitManifest;
use tl_graph::LineageId;
use tl_run::ArtifactId;
use tl_work::UnitKey;
#[test]
fn manifests_round_trip_with_compound_keys() {
    let mut m = CommitManifest::default();
    m.nodes
        .entry(LineageId("x".into()))
        .or_default()
        .ready
        .insert((Some("A".into()), UnitKey::Chunk("y".into())), ArtifactId("z".into()));
    let bytes = serde_json::to_vec(&m).unwrap();
    let decoded: CommitManifest = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(serde_json::to_vec(&decoded).unwrap(), bytes);
}
