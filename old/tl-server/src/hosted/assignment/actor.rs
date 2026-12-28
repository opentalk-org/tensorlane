//! A service owns its compute slot for the life of a single SDK connection.
//! The owner grants storage and forwards opaque TLS records if needed.
use super::*;
use crate::session::Client;
use tl_api::{ActorPeer, ActorRoute, OpenActor};
use tl_job::{JobAssignment, JobEvent, JobTask, WorkerId};
use tl_storage::ObjectStore;
use tl_store::{ActorActivation, ActorLog};
use tokio::sync::oneshot;

/// Open an activation only when its log covers exactly the assigned lease.
pub fn leased_actor<S>(
    activation: ActorActivation<S, JobAssignment>,
) -> Result<(Arc<JobAssignment>, ActorLog<S>)> {
    let (job, log) = activation.into_parts();
    let JobTask::StartActor { id, .. } = &job.task else {
        return Err(invalid("expected actor assignment"));
    };
    let lease = &job.lease;
    if !log.permits(
        id,
        &lease.run,
        &lease.store,
        lease.owner_term,
        &lease.authorization,
        lease.eviction_epoch,
    ) {
        return Err(Error::PermissionDenied("actor log outside assigned lease".into()));
    }
    Ok((job, log))
}

impl Nodes {
    pub(crate) async fn actor<S: ObjectStore + Clone + 'static, F: Future<Output = Result<()>>>(
        &self,
        owner: &Project<S>,
        caller: &Caller,
        auth: &Authority,
        request: OpenActor,
        client: Client<'_>,
        notify: impl FnOnce(ActorPeer) -> F,
    ) -> Result<()> {
        if owner.stage_source(caller, request.source.clone(), None).await?.is_some() {
            return Err(invalid("actor needs a staged Git source"));
        }
        let (ip, id, mut attempt) = self.trusted().await?;
        let (route, rx) = oneshot::channel();
        owner
            .start_actor_with(
                caller,
                request,
                Some(WorkerId(id)),
                move |activation, source, ticket, ready| async move {
                    let (job, mut log) = leased_actor(activation).map_err(|_| Error::PlanStale)?;
                    let JobTask::StartActor { id, spec } = &job.task else { return Err(Error::PlanStale) };
                    let lease = &job.lease;
                    let values = auth.secrets(&caller.principal, &spec.call.secret_names())?;
                    let lane = &attempt.guard.as_ref().and_then(|g| g.as_ref()).ok_or(Error::PlanStale)?.lane;
                    let file = tokio::task::spawn_blocking(move || source.pack_assignment())
                        .await
                        .map_err(runtime)??;
                    let length = file.metadata().map_err(runtime)?.len();
                    if !(1..=64 << 20).contains(&length) {
                        return Err(invalid("Git pack exceeds the staging budget"));
                    }
                    let scope =
                        tl_core::digest("actor-session-v1", [serde_json::to_vec(lease).map_err(runtime)?]);
                    let (offer, fetch) = peers::grant(&lease.run, scope, id)?;
                    let mut data = vec![b'A'];
                    serde_json::to_writer(
                        &mut data,
                        &(&*job, length, &*values, offer, ticket, log.session()),
                    )
                    .map_err(runtime)?;
                    lane.send(Payload::Bytes(data.into())).await?;
                    send_pack(lane, file, length).await?;
                    route
                        .send(Box::new(ActorRoute {
                            ca: fetch.ca,
                            cert: fetch.cert,
                            key: fetch.key,
                            verifier: fetch.verifier,
                            other: fetch.other,
                            scope: fetch.scope,
                            signature: fetch.signature,
                            expires_at_s: fetch.expires_at_s,
                        }))
                        .map_err(|_| Error::PlanStale)?;
                    let mut stop = log.cancellation();
                    let result = tokio::select! {
                        _=stop.changed()=>return Err(Error::PlanStale),
                        _=attempt.online.closed()=>return Err(runtime("actor node disconnected")),
                        result=dispatch(lane,client,&mut log,ready)=>result?,
                    };
                    attempt.guard.take();
                    result
                },
                |mut peer| async move {
                    let port = peer.address.parse::<u16>().map_err(|_| invalid("invalid actor port"))?;
                    peer.address = SocketAddr::new(ip, port).to_string();
                    peer.route = Some(rx.await.map_err(|_| Error::PlanStale)?);
                    notify(peer).await
                },
            )
            .await
    }
}

async fn dispatch<S: ObjectStore>(
    node: &Lane,
    mut client: Client<'_>,
    log: &mut ActorLog<S>,
    ready: oneshot::Sender<JobEvent>,
) -> Result<Result<JobEvent>> {
    let mut ready = Some(ready);
    loop {
        tokio::select! {
            data=client.receive(),if ready.is_none() || client.eager()=>{
                let data=data?;
                if ready.is_some() || !data.starts_with(b"T") || data.len()>65537 {
                    return Err(invalid("unexpected actor control"));
                }
                node.send(Payload::Bytes(data)).await?;
            }
            frame=node.receive()=>{
                let packet=frame?.ok_or_else(||runtime("actor node disconnected"))?;
                let Payload::Bytes(data)=&*packet else{return Err(Error::PlanStale)};
                if let Some(message)=data.strip_prefix(b"J"){
                    let reply=log.control(serde_json::from_slice(message).map_err(|_|invalid("invalid actor log request"))?).await?;
                    let mut data=vec![b'J'];
                    serde_json::to_writer(&mut data,&reply).map_err(runtime)?;
                    node.send(Payload::Bytes(data.into())).await?;
                } else if data.starts_with(b"T") && ready.is_none() && data.len()<=65537 {
                    client.send(data).await?;
                } else {
                    let event:Result<JobEvent>=serde_json::from_slice(data).map_err(|_|invalid("invalid actor event"))?;
                    if let Some(sender)=ready.take(){
                        sender.send(event?).map_err(|_|Error::PlanStale)?;
                    }else{
                        return Ok(event)
                    }
                }
            }
        }
    }
}
