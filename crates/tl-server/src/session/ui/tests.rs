//! What the Workbench needs from the owner, over real projects.
use super::*;
use crate::session::{Caller, Project};
use serde_json::Value;
use std::sync::Arc;

/// The owner's run and read futures are deep in a debug build; the server
/// itself runs them on 64 MiB worker stacks (see `lib.rs`), and so does this.
pub(in crate::session) fn on_worker_stack(
    scenario: impl Future<Output = Result<()>> + Send + 'static,
) -> Result<()> {
    let threads =
        tokio::runtime::Builder::new_multi_thread().thread_stack_size(64 << 20).enable_all().build().unwrap();
    threads.block_on(async {
        match tokio::spawn(scenario).await {
            Ok(result) => result,
            Err(failed) => std::panic::resume_unwind(failed.into_panic()),
        }
    })
}

/// SQL can make bytes that look like the address of a stored file. They open
/// nothing: only a file this project stores can be signed.
#[test]
fn a_forged_file_address_opens_nothing() -> Result<()> {
    on_worker_stack(async {
        let project = fixture::Fixture::new("let one = [1]\n")?;
        let forged = format!("SELECT arrow_cast(X'{}', 'FixedSizeBinary(52)') AS blob", "00".repeat(52));
        let answer = project.read(forged, None).await?;
        assert_eq!(answer["rows"][0]["blob"], "00".repeat(52));
        assert!(project.owner.sign_blob_descriptor(&project.caller, &[0; 52]).is_err());
        Ok(())
    })
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

mod changes;
mod cleanup;
mod evicted;
mod fixture;
mod large;
mod live;
mod plan;
mod scope;
mod storage;
