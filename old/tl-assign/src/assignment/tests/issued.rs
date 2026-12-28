//! The owner's capabilities never reach a worker message or return in one.
use crate::assignment::*;

const INPUTS: &str = concat!(
    r#"{"completion_order":false,"ready_scope":null,"subscribers":[],"#,
    r#""outgoing":null,"incoming":null,"closed_iterator":false,"recovery_size":null,"holds_rows":false,"live_recovery":false,"#,
    r#""replay":null,"actor":null,"bundle":false,"selected":null,"direct":{},"ordered":{},"gathered":{},"#,
    r#""selection":null,"widths":[],"fields":{},"slots":{},"#,
    r#""grants":{"media":false,"blocks":{},"metadata":{},"budget":null}}"#,
);
const BLOCK: &str = r#"{"schema":"s","rows":2,"columns":[],"keys":[],"shared":true}"#;

#[test]
fn issued_inputs_encode_only_the_plain_inputs() {
    let inputs = serde_json::from_str(INPUTS).unwrap();
    let issued = IssuedInputs { inputs, approved: tl_core::Set::from(["secret".into()]) };
    assert_eq!(serde_json::to_string(&issued).unwrap(), INPUTS);
}

#[test]
fn a_worker_cannot_authorize_its_own_block() {
    let forged = BLOCK.replacen('{', r#"{"authorized":true,"block":{"authorized":true},"#, 1);
    let mut block: ReceivedBlock = serde_json::from_str(&forged).unwrap();
    assert!(!block.authorized);
    block.authorized = true;
    assert_eq!(serde_json::to_string(&block).unwrap(), BLOCK);
}
