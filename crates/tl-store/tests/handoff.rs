use tl_graph::TargetPort;
use tl_work::{Destination, UnitKey, UnitReceipt};

#[test]
fn committed_artifact_belongs_to_the_requested_unit_and_port() {
    let job: serde_json::Value =
        serde_json::from_str(include_str!("../../../contracts/execution/expand.json")).unwrap();
    let event: serde_json::Value =
        serde_json::from_str(include_str!("../../../contracts/execution/committed.json")).unwrap();
    let work = &job["task"]["Execute"];
    let receipt: UnitReceipt = serde_json::from_value(event["update"]["Committed"].clone()).unwrap();
    let mut dest = Destination {
        output: TargetPort {
            node: serde_json::from_value(work["stage"]["node_id"].clone()).unwrap(),
            port: None,
        },
        unit: serde_json::from_value(work["units"][0].clone()).unwrap(),
    };
    assert_eq!(receipt.rows, 4);
    assert!(dest.matches(&receipt));
    dest.output.port = Some("other".into());
    assert!(!dest.matches(&receipt));
    dest.output.port = None;
    dest.unit = UnitKey::Global;
    assert!(!dest.matches(&receipt));
}
