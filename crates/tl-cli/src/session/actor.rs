//! Keep the authorization alive only while the SDK owns this pipe.
use super::{Item, Session};
use std::io::{Read, Write};
use tl_api::{OpenActor, Operation};
use tl_core::{Result, invalid, runtime};
impl Session {
    pub(crate) async fn actor(self, request: OpenActor) -> Result<()> {
        let mut response = self.request(Operation::OpenActor(Box::new(request))).await?;
        let (closed, rx) = tokio::sync::oneshot::channel();
        std::thread::Builder::new()
            .spawn(move || {
                let _ = std::io::stdin().read(&mut [0u8]);
                let _ = closed.send(());
            })
            .map_err(runtime)?;
        tokio::select! {
            _=rx=>Ok(()),
            result=async {
                let Some(Item::Actor(peer))=response.next().await? else{return Err(invalid("missing actor readiness"))};
                {
                    let mut out=std::io::stdout().lock();
                    serde_json::to_writer(&mut out,&peer).map_err(runtime)?;
                    writeln!(&mut out).map_err(runtime)?;
                    out.flush().map_err(runtime)?;
                }
                if response.next().await?.is_some(){return Err(invalid("unexpected actor control event"))}
                Ok(())
            }=>result,
        }
    }
}
