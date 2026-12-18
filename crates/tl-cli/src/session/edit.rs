use super::{Item, Lane, Session, control, receive};
use std::io::Read;
use tl_api::{EDIT_END, EDIT_FRAGMENT, EditRequest, FRAME_BYTES, Operation, Reply};
use tl_core::{Result, invalid, runtime};
use tl_net::{Payload, PeerStream};
use tl_run::CommitId;

impl Session {
    // The SDK supplies a finite spooled file. This connection is dedicated
    // to the upload so an early rejection cannot leak queued fragments into
    // the next request.
    pub(crate) async fn edit(self, request: EditRequest, input: impl Read) -> Result<CommitId> {
        let mut response = self.request(Operation::Edit(Box::new(request))).await?;
        let lane = response.lane.as_ref().ok_or_else(|| runtime("missing upload channel"))?;
        tokio::select! {
            biased;
            packet = receive(lane) => {
                let frame = packet?;
                return match control(&frame)? {
                    Reply::Failed(error) => Err(error),
                    _ => Err(invalid("premature edit response")),
                };
            }
            result = upload(lane, input) => result?,
        }
        let Some(Item::Edited(id)) = response.next().await? else {
            return Err(invalid("missing edit acknowledgment"));
        };
        if id.is_empty() || response.next().await?.is_some() {
            return Err(invalid("invalid edit acknowledgment"));
        }
        Ok(id)
    }
}

async fn upload(lane: &Lane, mut input: impl Read) -> Result<()> {
    let mut total = 0u64;
    loop {
        let mut frame = vec![0; FRAME_BYTES];
        frame[0] = EDIT_FRAGMENT;
        let n = input.read(&mut frame[1..]).map_err(runtime)?;
        if n == 0 {
            break;
        }
        total = total.checked_add(n as u64).ok_or_else(|| invalid("edit size overflow"))?;
        frame.truncate(n + 1);
        lane.send(Payload::Bytes(frame.into())).await?;
    }
    let mut end = vec![EDIT_END];
    end.extend_from_slice(&total.to_le_bytes());
    lane.send(Payload::Bytes(end.into())).await
}
