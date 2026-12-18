//! Shared authenticated endpoint. Requests are decoded here exactly once.
//! A channel carries successive operations, each ending in Done or Failed.
use crate::{Credential, Permission, Registry};
use futures::future::join_all;
use tl_api::{FRAME_BYTES, Operation, PROTOCOL_VERSION, Reply, Request, SESSION_STREAMS, WINDOW_FRAMES};
use tl_coord::Project;
use tl_core::{Result, invalid, runtime};
use tl_net::{Channel, Credit, Payload, PeerStream};
use tl_run::{Caller, StoreId};
use tl_storage::ObjectStore;
use tokio::sync::watch;

mod sql;
mod stream;

type Lane = Channel<Payload>;

pub(super) fn windows() -> [Credit; SESSION_STREAMS] {
    [Credit { frames: WINDOW_FRAMES, bytes: FRAME_BYTES as u64 }; SESSION_STREAMS]
}

async fn send(lane: &Lane, reply: Reply) -> Result<()> {
    let mut bytes = serde_json::to_vec(&reply).map_err(runtime)?;
    if bytes.len() > FRAME_BYTES {
        let error = invalid("project diagnostic exceeds the session frame budget");
        bytes = serde_json::to_vec(&Reply::Failed(error)).map_err(runtime)?;
    }
    lane.send(Payload::Bytes(bytes.into())).await
}

async fn receive(lane: &Lane) -> Result<Request> {
    let packet = lane.receive().await?.ok_or_else(|| runtime("end of session"))?;
    let Payload::Bytes(data) = &*packet else { return Err(invalid("expected a request")) };
    serde_json::from_slice(data).map_err(|_| invalid("invalid request"))
}

pub(super) async fn serve<S: ObjectStore + Clone + 'static>(
    lanes: Vec<Lane>,
    registry: &impl Registry<Owner = Project<S>>,
    credential: &Credential,
    store: &StoreId,
    mut stop: watch::Receiver<()>,
) {
    // A stalled preface or partial first frame must not occupy a client
    // slot indefinitely. Established idle clients have no such deadline.
    let handshake = tokio::time::timeout(std::time::Duration::from_secs(5), lanes[0].receive());
    let frame = tokio::select! {
        _ = stop.changed() => return,
        received = handshake => match received {
            Ok(Ok(Some(frame))) => frame,
            _ => return,
        }
    };
    if !matches!(&*frame, Payload::Bytes(data) if matches!(serde_json::from_slice(data), Ok(PROTOCOL_VERSION)))
    {
        return;
    }
    drop(frame);
    let ready = Reply::Ready { version: PROTOCOL_VERSION, store: store.clone() };
    if send(&lanes[0], ready).await.is_err() {
        return;
    }
    join_all(lanes.into_iter().enumerate().map(|(index, lane)| {
        let mut stop = stop.clone();
        async move {
            loop {
                let request: Request = tokio::select! {
                    biased;
                    _ = stop.changed() => break,
                    result = receive(&lane) => match result {
                        Ok(req) => req,
                        Err(_) => break,
                    }
                };
                // A cancel crossing a terminal reply precedes the next
                // request on this ordered stream and can be discarded.
                if matches!(request.operation, Operation::Cancel) {
                    continue;
                }
                let subscription = matches!(request.operation, Operation::Health { watch: true });
                let result = match registry.authorize(credential, &request.store, Permission::Read) {
                    Err(e) => Err(e),
                    Ok((owner, caller)) => {
                        // Cancellation remains live during execution and blocked
                        // sends. Dropping this read releases the snapshot guard.
                        tokio::select! {
                            biased;
                            _ = stop.changed(), if subscription => Ok(()),
                            incoming = receive(&lane) => match incoming {
                                Ok(Request { store: target, operation: Operation::Cancel }) if &target == store => Ok(()),
                                _ => break,
                            },
                            result = execute(&lane, index, owner, caller, request.operation) => result,
                        }
                    }
                };
                let terminal = result.map_or_else(Reply::Failed, |_| Reply::Done);
                tokio::select! {
                    biased;
                    sent = send(&lane, terminal) => if sent.is_err() { break },
                    _ = stop.changed(), if subscription => break,
                }
            }
        }
    })).await;
}

async fn execute<S: ObjectStore + Clone + 'static>(
    lane: &Lane,
    index: usize,
    owner: &Project<S>,
    caller: Caller,
    operation: Operation,
) -> Result<()> {
    match operation {
        Operation::Health { watch } if !watch || index != 0 => {
            let mut updates = owner.health(&caller)?;
            loop {
                let state = updates.borrow_and_update().clone();
                send(lane, Reply::Health(state)).await?;
                if !watch {
                    return Ok(());
                }
                updates.changed().await.map_err(runtime)?;
            }
        }
        Operation::Plan(request) if index != 0 => {
            let summary = owner.plan(&caller, *request).await?;
            stream::plan(lane, summary).await
        }
        Operation::Sql { branch, query } if index != 0 => {
            let result = owner.sql(&caller, branch, query).await?;
            sql::stream(lane, result).await
        }
        _ => Err(invalid("reserved control stream")),
    }
}
