//! Session handlers for outer-boundary operations: schema discovery,
//! changefeeds (`Subscribe`), direct blob put/sign, continuous runs,
//! runtime telemetry and online service stats.
use super::{Caller, Hosted, ObjectStore, Port, Project, Reply};
use crate::identity::Keys;
use std::sync::{Arc, OnceLock};
use tl_api::{BlobPutRequest, BlobSignRequest, ContinuousRun, Operation, SubscribeRequest};
use tl_core::{Result, invalid, runtime};

static SESSION_MEDIA: OnceLock<super::ui::Media> = OnceLock::new();

pub(super) fn session_media() -> &'static super::ui::Media {
    SESSION_MEDIA.get_or_init(super::ui::Media::default)
}

pub(super) async fn dispatch<S: ObjectStore + Clone + 'static>(
    port: Port<'_>,
    owner: &Project<S>,
    caller: &Caller,
    op: Operation,
    keys: &Arc<Keys>,
    hosted: Option<Hosted<'_>>,
) -> Result<()> {
    match op {
        Operation::Schema { branch, commit } => schema(port, owner, caller, branch, commit).await,
        Operation::Subscribe(req) => subscribe(port, owner, caller, req).await,
        Operation::BlobPut(req) => blob_put(port, owner, caller, keys, req).await,
        Operation::BlobSign(req) => blob_sign(port, owner, caller, keys, req).await,
        Operation::RunContinuous(req) => {
            run_continuous(port, owner, caller, keys, *req, hosted.is_some()).await
        }
        Operation::Telemetry => telemetry(port, owner, caller).await,
        Operation::OnlineServices => online_services(port, owner, caller).await,
        _ => Err(invalid("reserved control stream")),
    }
}

async fn schema<S: ObjectStore + Clone + 'static>(
    port: Port<'_>,
    owner: &Project<S>,
    caller: &Caller,
    branch: String,
    commit: Option<tl_run::CommitId>,
) -> Result<()> {
    let report = owner.schema(caller, branch, commit).await?;
    port.send(Reply::Schema(Box::new(report))).await
}

async fn subscribe<S: ObjectStore + Clone + 'static>(
    port: Port<'_>,
    owner: &Project<S>,
    caller: &Caller,
    req: SubscribeRequest,
) -> Result<()> {
    let mut rx = owner.subscribe(caller, req).await?;
    while let Some(item) = rx.recv().await {
        let (delta, _batches) = item?;
        port.send(Reply::Delta(Box::new(delta))).await?;
    }
    Ok(())
}

async fn blob_put<S: ObjectStore + Clone + 'static>(
    port: Port<'_>,
    owner: &Project<S>,
    caller: &Caller,
    keys: &Keys,
    req: BlobPutRequest,
) -> Result<()> {
    if req.length > (128 << 20) {
        return Err(invalid("blob upload exceeds 128 MiB limit"));
    }
    keys.upload(caller, req.length).await;
    let mut bytes = Vec::with_capacity((req.length as usize).min(1 << 20));
    while (bytes.len() as u64) < req.length {
        let chunk = port.upload().await?.ok_or_else(|| runtime("interrupted blob upload"))?;
        if (bytes.len() + chunk.len()) as u64 > req.length {
            return Err(invalid("blob upload exceeded declared length"));
        }
        bytes.extend_from_slice(&chunk);
    }
    port.uploaded().await?;
    let receipt = owner.put_blob(caller, bytes, req.ttl_s).await?;
    keys.files.learn(caller, [receipt.hash.clone()]);
    port.send(Reply::Blob(Box::new(receipt))).await
}

async fn blob_sign<S: ObjectStore + Clone + 'static>(
    port: Port<'_>,
    owner: &Project<S>,
    caller: &Caller,
    keys: &Keys,
    req: BlobSignRequest,
) -> Result<()> {
    keys.files.check(caller, [&crate::identity::file_hash(&req.descriptor)])?;
    let (length, reader) = owner.sign_blob_descriptor(caller, &req.descriptor)?;
    let ttl_s = req.ttl_s.unwrap_or(600).clamp(1, 86_400);
    let signed = session_media().sign_reader("", length, reader, ttl_s)?;
    port.send(Reply::SignedMedia(Box::new(signed))).await
}

async fn run_continuous<S: ObjectStore + Clone + 'static>(
    port: Port<'_>,
    owner: &Project<S>,
    caller: &Caller,
    keys: &Arc<Keys>,
    req: ContinuousRun<tl_api::Source>,
    hosted: bool,
) -> Result<()> {
    let ContinuousRun { run, options } = req;
    let run = super::source::run(owner, caller, run, hosted).await?;
    let req = ContinuousRun { run, options };
    let (keys, principal) = (keys.clone(), caller.principal.clone());
    let revoked = async move { drop(keys.revoked(&principal).await) };
    let info = owner.run_continuous(caller, req, revoked).await?;
    port.send(Reply::Run(Box::new(info))).await
}

async fn telemetry<S: ObjectStore + Clone + 'static>(
    port: Port<'_>,
    owner: &Project<S>,
    caller: &Caller,
) -> Result<()> {
    let report = owner.telemetry(caller)?;
    port.send(Reply::Telemetry(Box::new(report))).await
}

async fn online_services<S: ObjectStore + Clone + 'static>(
    port: Port<'_>,
    owner: &Project<S>,
    caller: &Caller,
) -> Result<()> {
    let services = owner.online_services(caller)?;
    port.send(Reply::OnlineServices(services)).await
}

#[cfg(test)]
mod tests {
    use super::*;

    use hyper::body::Bytes;
    use std::sync::Arc;

    #[tokio::test]
    async fn session_media_keeps_signed_ticket_live() -> Result<()> {
        let data = Bytes::from_static(b"RIFF\x04\x00\x00\x00WAVE");
        let len = data.len() as u64;
        let reader = tl_store::MediaReader::Local(Arc::new(move |r: std::ops::Range<u64>| {
            let chunk = data.slice(r.start as usize..r.end as usize);
            Box::pin(async move { Ok(chunk) })
        }));
        let signed = session_media().sign_reader("alice", len, reader, 60)?;
        assert!(session_media().range_blind(Some("alice"), &signed.ticket, "").await?.is_some());
        assert!(session_media().range_blind(Some("bob"), &signed.ticket, "").await?.is_none());
        let resp = session_media().range_blind(Some("alice"), &signed.ticket, "bytes=0-11").await?.unwrap();
        assert_eq!(resp.status(), 206);
        assert_eq!(resp.headers()["content-type"], "audio/wav");
        Ok(())
    }
}
