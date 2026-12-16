use tl_graph::TargetPort;
use tl_job::{Execution, JobEvent, JobUpdate};
use tl_store::Destination;
use tl_work::UnitKey;

#[test]
fn committed_artifact_belongs_to_the_requested_unit_and_port() {
    let job: serde_json::Value =
        serde_json::from_str(include_str!("../../../contracts/execution/expand.json")).unwrap();
    let event: JobEvent =
        serde_json::from_str(include_str!("../../../contracts/execution/committed.json")).unwrap();
    let work: Execution = serde_json::from_value(job["task"]["Execute"].clone()).unwrap();
    let JobUpdate::Committed(receipt) = event.update else { panic!() };
    let mut dest = Destination {
        output: TargetPort { node: work.stage.node_id, port: None },
        unit: work.units.into_iter().next().unwrap(),
    };
    assert_eq!(receipt.rows, 4);
    assert!(dest.matches(&receipt));
    dest.output.port = Some("other".into());
    assert!(!dest.matches(&receipt));
    dest.output.port = None;
    dest.unit = UnitKey::Global;
    assert!(!dest.matches(&receipt));
}
