//! One suite of stored requests and answers, against a local owner and a
//! hosted server. The SDKs run the same cases.
use std::process::Command;

#[test]
fn both_deployments_answer_every_case_alike() {
    let suite = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/api/suite.py");
    let status = Command::new("python3").args(["-B", suite, env!("CARGO_BIN_EXE_tl")]).status().unwrap();
    assert!(status.success());
}
