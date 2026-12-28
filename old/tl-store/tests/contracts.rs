use tl_graph::LineageId;
use tl_run::ArtifactId;
use tl_store::CommitManifest;
use tl_work::{UnitKey, UnitPage};
#[test]
fn manifests_round_trip_with_compound_keys() {
    let mut page = UnitPage::default();
    page.ready.insert((Some("A".into()), UnitKey::Chunk("y".into())), ArtifactId("z".into()));
    let encoded = serde_json::to_vec(&page).unwrap();
    let decoded: UnitPage = serde_json::from_slice(&encoded).unwrap();
    assert_eq!(serde_json::to_vec(&decoded).unwrap(), encoded);
    let mut m = CommitManifest::default();
    m.nodes.entry(LineageId("x".into())).or_default().execution = Some(tl_core::digest("page", [encoded]));
    let bytes = serde_json::to_vec(&m).unwrap();
    let decoded: CommitManifest = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(serde_json::to_vec(&decoded).unwrap(), bytes);
}
