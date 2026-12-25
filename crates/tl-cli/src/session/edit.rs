use super::{Item, Lane, Session, control, receive};
use std::io::Read;
mod hosted;
mod overrides;
use tl_api::{EDIT_END, EDIT_FRAGMENT, EditRequest, FRAME_BYTES, Operation, Reply};
use tl_core::{Result, invalid, runtime};
use tl_net::{Payload, PeerStream};
use tl_run::CommitId;

impl Session {
    // The SDK supplies a finite spooled file. This connection is dedicated
    // to the upload so an early rejection cannot leak queued fragments into
    // the next request.
    pub(crate) async fn edit<U: Future<Output = Result<Vec<(String, String)>>>>(
        self,
        request: EditRequest,
        input: impl Read,
        put: impl Fn(Vec<u8>, Vec<u8>) -> U,
    ) -> Result<(CommitId, u64)> {
        let mut response = self.request(Operation::Edit(Box::new(request.with(Into::into)))).await?;
        let lane = response.lane.as_ref().ok_or_else(|| runtime("missing upload channel"))?;
        if self.hosted {
            hosted::upload(&mut response, input, put).await?;
        } else {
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
        }
        let Some(Item::Control(Reply::Edited { commit_id, rows })) = response.next().await? else {
            return Err(invalid("missing edit acknowledgment"));
        };
        if commit_id.is_empty() || rows == 0 || response.next().await?.is_some() {
            return Err(invalid("invalid edit acknowledgment"));
        }
        Ok((commit_id, rows))
    }
}

fn read_chunk(input: &mut impl Read, buf: &mut [u8]) -> Result<usize> {
    let mut filled = 0;
    while filled < buf.len() {
        let n = input.read(&mut buf[filled..]).map_err(runtime)?;
        if n == 0 {
            break;
        }
        filled += n;
    }
    Ok(filled)
}

async fn send_fragment(lane: &Lane, data: &[u8]) -> Result<()> {
    #[cfg(target_os = "linux")]
    if lane.carrier() == tl_net::Carrier::Unix && data.len() >= tl_api::SHARED_THRESHOLD {
        let sealed = tl_net::Sealed::create(|mut file| {
            use std::io::Write;
            file.write_all(&tl_api::shared_header(EDIT_FRAGMENT)).map_err(runtime)?;
            file.write_all(data).map_err(runtime)
        })?;
        return lane.send(Payload::Shared(sealed)).await;
    }
    for chunk in data.chunks(FRAME_BYTES - 1) {
        let mut frame = Vec::with_capacity(chunk.len() + 1);
        frame.push(EDIT_FRAGMENT);
        frame.extend_from_slice(chunk);
        lane.send(Payload::Bytes(frame.into())).await?;
    }
    Ok(())
}

pub(super) async fn upload(lane: &Lane, mut input: impl Read) -> Result<()> {
    let mut total = 0u64;
    #[cfg(target_os = "linux")]
    let shared = lane.carrier() == tl_net::Carrier::Unix;
    #[cfg(not(target_os = "linux"))]
    let shared = false;
    let max_chunk = if shared { tl_api::LOCAL_FRAME_BYTES - tl_api::SHARED_HEADER } else { FRAME_BYTES - 1 };
    let mut buf = vec![0; max_chunk];
    loop {
        let n = read_chunk(&mut input, &mut buf)?;
        if n == 0 {
            break;
        }
        total = total.checked_add(n as u64).ok_or_else(|| invalid("edit size overflow"))?;
        send_fragment(lane, &buf[..n]).await?;
    }
    let mut end = vec![EDIT_END];
    end.extend_from_slice(&total.to_le_bytes());
    lane.send(Payload::Bytes(end.into())).await
}

impl Session {
    pub(crate) async fn stage_source(&self, plan: &tl_api::Plan) -> Result<()> {
        if !self.hosted {
            return self.stage_overrides(plan).await;
        }
        if !plan.overrides.is_empty() {
            return Err(invalid("cannot transfer local dependency overrides"));
        }
        let mut response = self.request(Operation::StageSource(plan.source.clone())).await?;
        let Some(Item::Control(Reply::Source { needed })) = response.next().await? else {
            return Err(invalid("missing source transfer decision"));
        };
        if needed {
            let repo = tl_repo::GitRepository::open(&std::env::current_dir().map_err(runtime)?)?;
            let source = repo.pinned_source(&plan.source)?;
            let current = tl_lang::Frontend::new(tl_sql::validate_view).compile(&source)?;
            tl_lang::portable(&current.graph)?;
            let file = repo.pack_source(&plan.source)?;
            if file.metadata().map_err(runtime)?.len() > 64 << 20 {
                return Err(invalid("Git pack exceeds the 64 MiB staging budget"));
            }
            let lane = response.lane.as_ref().unwrap();
            upload(lane, file).await?;
        }
        response.end("unexpected source transfer response").await
    }
}

impl Session {
    /// Relay Git with transport backpressure. Only the authenticated end marker
    /// allows the local owner to verify the pack and advance the tracking record.
    pub(crate) async fn fetch(&self, remote: String, branch: String) -> Result<tl_run::Origin> {
        if self.hosted {
            return self
                .hosted_copy(remote, branch, tl_api::Delegation::Fetch, None)
                .await
                .map(|(origin, _)| origin);
        }
        if !tl_run::remote_name(&remote) {
            return Err(invalid("fetch requires alias:project"));
        }
        let source = Self::upstream(&remote).await?;
        if !source.hosted
            && let Some(origin) = self.cached_override(&source, &remote, &branch).await?
        {
            return Ok(origin);
        }
        let mut input = source.request(Operation::ExportSource(branch.clone())).await?;
        let Some(Item::Control(Reply::Origin(origin))) = input.next().await? else {
            return Err(invalid("missing remote origin"));
        };
        if origin.branch != branch || origin.store != source.store {
            return Err(invalid("remote origin mismatch"));
        }
        let output = self.request(Operation::Track { remote, origin: origin.clone() }).await?;
        input.relay(&output).await?;
        relay_git(output.lane.as_ref().unwrap(), input).await?;
        output.end("unexpected tracking response").await?;
        Ok(*origin)
    }
}

async fn relay_git(lane: &Lane, mut input: super::Responses) -> Result<()> {
    let mut total = 0u64;
    while let Some(item) = input.next().await? {
        let Item::Source(frame) = item else { return Err(invalid("expected Git data")) };
        let body = super::tagged_payload(&frame, EDIT_FRAGMENT, "invalid Git data")?;
        total += body.len() as u64;
        if total > 64 << 20 || body.is_empty() {
            return Err(invalid("invalid Git transfer size"));
        }
        send_fragment(lane, body.as_slice()).await?;
    }
    let mut end = vec![EDIT_END];
    end.extend_from_slice(&total.to_le_bytes());
    lane.send(Payload::Bytes(end.into())).await
}

impl Session {
    pub(super) async fn upload_to(
        &self,
        remote: Session,
        name: &str,
        destination: String,
        tracked: Option<tl_run::Origin>,
        expected: Option<tl_run::Origin>,
        copy: crate::CopyPack,
    ) -> Result<String> {
        let mut offer = self.request(Operation::Offer(name.to_owned())).await?;
        let Some(Item::Control(Reply::Offer(mut pack))) = offer.next().await? else {
            return Err(invalid("missing source manifest"));
        };
        if pack.origin.branch != name
            || pack.origin.store != self.store
            || self.hosted != tracked.is_some()
            || tracked.as_ref().is_some_and(|o| o != &pack.origin)
        {
            return Err(tl_core::Error::PlanStale);
        }
        pack.expected = expected;
        let source = pack.origin.clone();
        let mut target = remote.request(Operation::Import(destination, pack)).await?;
        let lane = target.lane.as_ref().unwrap();
        let transfer = async {
            if self.hosted {
                let mut stream = self.request(Operation::ExportSource(source.branch.clone())).await?;
                let Some(Item::Control(Reply::Origin(origin))) = stream.next().await? else {
                    return Err(invalid("missing Git origin"));
                };
                if *origin != source {
                    return Err(tl_core::Error::PlanStale);
                }
                if !matches!(stream.next().await?, Some(Item::Source(_))) {
                    return Err(invalid("missing source metadata"));
                }
                relay_git(lane, stream).await
            } else {
                let repo = tl_repo::GitRepository::open(&std::env::current_dir().map_err(runtime)?)?;
                let file = repo.pack_source(&tl_run::Preview::Commit(source.git))?;
                if file.metadata().map_err(runtime)?.len() > 64 << 20 {
                    return Err(invalid("Git pack exceeds the 64 MiB staging budget"));
                }
                upload(lane, file).await
            }
        };
        tokio::select! {
            biased;
            packet=receive(lane)=>return Err(match control(&*packet?)? {
                Reply::Failed(error)=>error,
                _=>invalid("premature push response"),
            }),
            result=transfer=>result?,
        }
        let mut reply = target.next().await?;
        if self.hosted {
            let Some(Item::Source(frame)) = offer.next().await? else {
                return Err(invalid("missing remote column grants"));
            };
            if let Some(Item::Source(grant)) = reply {
                let (Payload::Bytes(reads), Payload::Bytes(write)) = (&*frame, &*grant) else {
                    return Err(invalid("invalid transfer capabilities"));
                };
                let tag = copy(reads[1..].to_vec(), write[1..].to_vec()).await?;
                let mut ack = vec![EDIT_FRAGMENT];
                serde_json::to_writer(&mut ack, &tag).map_err(runtime)?;
                target.lane.as_ref().unwrap().send(Payload::Bytes(ack.into())).await?;
                reply = target.next().await?;
            }
            offer.finish_read().await?;
        } else {
            let source = offer.lane.as_ref().unwrap();
            if let Some(Item::Source(frame)) = reply {
                let Payload::Bytes(data) = &*frame else { return Err(invalid("invalid grant")) };
                source.send(Payload::Bytes(data.clone())).await?;
                offer.relay(&target).await?;
                reply = target.next().await?;
            } else {
                let mut decline = vec![EDIT_FRAGMENT];
                decline.extend_from_slice(b"null");
                source.send(Payload::Bytes(decline.into())).await?;
            }
            offer.end("unexpected upload response").await?;
        }
        let Some(Item::Control(Reply::Moved(Some(id)))) = reply else {
            return Err(invalid("missing push receipt"));
        };
        target.end("unexpected push response").await?;
        Ok(id)
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use tl_api::{SHARED_HEADER, SHARED_THRESHOLD, shared_tag};
    use tl_net::Credit;

    #[tokio::test]
    async fn local_unix_upload_switches_to_shared_memfd_at_threshold() -> Result<()> {
        let (a, b) = tokio::net::UnixStream::pair().map_err(runtime)?;
        let uid = rustix::process::geteuid().as_raw();
        let windows = [Credit { frames: 4, bytes: tl_api::LOCAL_WINDOW_BYTES }];
        let client = tl_net::unix(a, uid, &windows)?.remove(0);
        let server = tl_net::unix(b, uid, &windows)?.remove(0);

        // 1. Small upload (< 64 KiB) stays on Payload::Bytes.
        let small = vec![b's'; 1024];
        let recv_small = async {
            let f = server.receive().await?.unwrap();
            assert!(matches!(&*f, Payload::Bytes(d) if d[0] == EDIT_FRAGMENT && d.len() == 1025));
            let end = server.receive().await?.unwrap();
            assert!(matches!(&*end, Payload::Bytes(d) if d[0] == EDIT_END));
            Ok::<_, tl_core::Error>(())
        };
        tokio::try_join!(upload(&client, small.as_slice()), recv_small)?;

        // 2. Large upload (>= 64 KiB) travels as Payload::Shared(Sealed) over memfd.
        let large = vec![b'L'; SHARED_THRESHOLD + 4096];
        let recv_large = async {
            let f = server.receive().await?.unwrap();
            let Payload::Shared(sealed) = &*f else { panic!("expected Payload::Shared for large upload") };
            let hdr = sealed.read_header::<SHARED_HEADER>()?;
            assert_eq!(shared_tag(&hdr)?, EDIT_FRAGMENT);
            let mapped = sealed.map()?;
            assert_eq!(&mapped[SHARED_HEADER..], large.as_slice());
            let end = server.receive().await?.unwrap();
            assert!(matches!(&*end, Payload::Bytes(d) if d[0] == EDIT_END));
            Ok::<_, tl_core::Error>(())
        };
        tokio::try_join!(upload(&client, large.as_slice()), recv_large)?;
        Ok(())
    }
}
