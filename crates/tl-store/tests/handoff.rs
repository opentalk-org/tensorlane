#[path = "../../tl-work/tests/support/branch.rs"]
mod branch;
use tl_graph::{ComputeShape, TargetPort};
use tl_work::{Destination, UnitKey, UnitReceipt};

#[test]
fn committed_artifact_belongs_to_the_requested_unit_and_port() {
    let (_, stage, units) = branch::task(ComputeShape::Expand1ToN);
    let event: serde_json::Value = serde_json::from_str(receipt::EVENT).unwrap();
    let receipt: UnitReceipt = serde_json::from_value(event["update"]["Committed"].clone()).unwrap();
    let mut dest = Destination {
        output: TargetPort { node: stage.node_id, port: None },
        unit: units.into_iter().next().unwrap(),
    };
    assert_eq!(receipt.ports[""].rows, 4);
    assert!(dest.matches(&receipt));
    dest.output.port = Some("other".into());
    assert!(!dest.matches(&receipt));
    dest.output.port = None;
    dest.unit = UnitKey::Global;
    assert!(!dest.matches(&receipt));
}

#[path = "../../tl-work/tests/support/receipt.rs"]
mod receipt;
