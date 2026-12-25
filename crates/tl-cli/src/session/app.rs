use super::{Item, Operation, Reply, Result, Session, invalid, ui::Ended};
use std::path::Path;
use tl_api::{AppAccess, AppRequest};
use tl_core::runtime;

/// Have the owner of `store` give an app its token, starting a private host when
/// no process owns it, exactly as `tl` commands in `checkout` do. The future
/// resolves once the owner stops or the link breaks; dropping it ends the token.
pub async fn attach_app(store: &Path, checkout: &Path, request: AppRequest) -> Result<(AppAccess, Ended)> {
    let binary = std::env::current_exe().map_err(runtime)?;
    let session = Session::connect_in(store, Some(&binary), Some(checkout)).await?;
    let mut replies = session.request(Operation::App(Box::new(request))).await?;
    let Some(Item::Control(Reply::App(access))) = replies.next().await? else {
        return Err(invalid("missing app token"));
    };
    let ended: Ended = Box::pin(async move {
        // Errors and a clean end both mean that this owner is gone.
        let _ = replies.end("unexpected app response").await;
        drop(session);
    });
    Ok((*access, ended))
}
