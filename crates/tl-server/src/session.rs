//! Shared authenticated endpoint. Requests are decoded here exactly once.
//! A channel carries successive operations, each ending in Done or Failed.
use crate::{Ask, Credential, Registry, identity::Keys};
use std::sync::Arc;
use futures::future::join_all;
use tl_api::{
    FRAME_BYTES, Observe, Operation, PROTOCOL_VERSION, Reply, Request, SESSION_STREAMS, WINDOW_FRAMES,
};
use tl_coord::Project;
use tl_core::{Result, invalid, runtime};
use tl_net::{Channel, Credit, Payload, PeerStream};
use tl_run::Caller;
use tl_storage::ObjectStore;
use tokio::sync::watch;

mod actor;
mod app;
mod boundary;
mod budget;
pub(crate) use budget::Budget;
mod edit;
mod execute;
pub(crate) mod http;
mod observation;
mod port;
mod project;
mod repeat;
mod source;
mod sql;
mod stream;
mod transfer;
pub(super) mod ui;

pub(crate) use actor::Client;
pub(crate) use app::Greeting;
use execute::{endless, execute};
pub(crate) use port::Port;
use port::send;
type Lane = Channel<Payload>;
type Hosted<'a> = (&'a crate::hosted::Nodes, &'a std::sync::Arc<crate::identity::Authority>);

pub(super) fn windows(local: bool) -> [Credit; SESSION_STREAMS] {
    std::array::from_fn(|i| Credit { frames: WINDOW_FRAMES, bytes: tl_api::session_window_bytes(local, i) })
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
    keys: &Arc<Keys>,
    greeting: Greeting,
    hosted: Option<Hosted<'_>>,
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
    let Greeting { store, payload_profile, repository, build, local } = greeting;
    let ready =
        Reply::Ready { version: PROTOCOL_VERSION, store: store.clone(), payload_profile, repository, build };
    let local = local.as_ref();
    // Every lane checks requests against the same store.
    let store = &store;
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
                let subscription = endless(&request.operation);
                let edit = (hosted.is_some() && matches!(request.operation,Operation::OpenActor(_))) || matches!(request.operation, Operation::Delegate{..} | Operation::Edit(_) | Operation::BlobPut(_) | Operation::StageSource(_) | Operation::Track { .. } | Operation::Pull(_) | Operation::Offer(_) | Operation::Import(..) | Operation::Federated(..));
                let ask = Ask::Operation(&request.operation);
                let result = match registry.authorize(credential, &request.store, ask) {
                    Err(e) => Err(e),
                    Ok(_) if matches!(request.operation, Operation::StepDown) => match local {
                        Some(local) => local.tenure.release(true).await,
                        None => Err(invalid("a hosted owner never steps down for a client")),
                    },
                    // The edit stream owns the only receiver for this operation.
                    // A concurrent cancellation read would consume a fragment.
                    Ok((owner, caller)) if edit => tokio::select! {
                        biased;
                        _ = stop.changed() => break,
                        result = execute(Port::Frames(&lane), index, owner, caller, request.operation, keys, hosted) => result,
                    },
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
                            result = async { match request.operation {
                                Operation::App(request) if index != 0 && let Some(local) = local => app::serve(&lane, local, *request).await,
                                Operation::Ui { listen, branch, visitors } if index != 0 && let Some(local) = local => {
                                    ui::serve(&lane, local, listen, branch, visitors).await
                                }
                                operation => execute(Port::Frames(&lane), index, owner, caller, operation, keys, hosted).await,
                            }} => result,
                        }
                    }
                };
                let rejected_edit = edit && result.is_err();
                let terminal = result.map_or_else(Reply::Failed, |_| Reply::Done);
                tokio::select! {
                    biased;
                    sent = send(&lane, terminal) => if sent.is_err() { break },
                    _ = stop.changed(), if subscription => break,
                }
                // Failed binding can leave queued body bytes. Close this
                // lane cleanly after the diagnostic. Reading those bytes as
                // another request would reset it and discard the failure.
                if rejected_edit {
                    let _ = lane.finish();
                    break;
                }
            }
        }
    })).await;
}
