//! Assignments cross the network in these exact bytes.
use super::*;

// Captured before the owner's capabilities left these types.
const INPUTS: &str = r#"{"pinned":["root"],"pin_blobs":true,"completion_order":true,"ready_scope":"Global","subscribers":[""],"outgoing":{"id":"edge","columns":{"a":1}},"incoming":null,"closed_iterator":false,"recovery_size":3,"holds_rows":false,"live_recovery":true,"replay":null,"actor":null,"bundle":true,"selected":{"slots":["a"],"rows":[[1,2]],"filtered":{"selected":[4],"pages":[[[1],[]]]},"merge":{"":[{"columns":[],"original":[],"indices":[0,3]}]},"copies":{"":{"steps":[[0,2,{"start":0,"end":3},1]],"reads":{"2":[]}}}},"direct":{"a":[[5,{"hash":"h","files":true,"len":9}],[6,null]]},"ordered":{"b":[1,0]},"gathered":{"c":[{"media":false,"blocks":{},"metadata":{},"budget":null},[[7]]]},"selection":null,"widths":[2,3],"fields":{"a":{"name":"v","ty":"Int","key":false}},"slots":{"b":["root",[{"name":"v","ty":"Int","key":false}],[0]]},"grants":{"media":false,"blocks":{},"metadata":{},"budget":null}}"#;

#[test]
fn inputs_keep_their_wire_bytes() {
    let inputs: RemoteInputs = serde_json::from_str(INPUTS).unwrap();
    assert_eq!(serde_json::to_string(&inputs).unwrap(), INPUTS);
}
