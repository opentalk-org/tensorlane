//! Files that rows refer to: uploads that a later edit names, and links that open one file for a while.
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use futures::{StreamExt, TryStreamExt, stream};
use hyper::body::Incoming;
use hyper::{HeaderMap, Method, Request, Response, StatusCode};
use ring::hmac;
use tl_api::{BlobPutRequest, BlobReceipt, BlobSignRequest, Reply, SignedMedia};
use tl_core::{Error, Result, invalid, raw_hash, runtime};
use tl_run::{Caller, CommitId, Scope, StoreId};

use crate::auth::Refusal;
use crate::http::{Answer, Body, drain, lines, plain, readable, streamed};
use crate::listen::Way;
use crate::neighbours::{Slot, forward};
use crate::ops::Task;
use crate::registry::now_s;
use crate::sealing::{hex, unhex};
use crate::server::Server;

/// How long an upload waits for a row, unless its request says otherwise.
const WAIT_S: u64 = 24 * 3600;
/// The longest wait, which is also that of the engine. Nothing else gives up an upload that no row names.
const LONGEST_WAIT_S: u64 = 7 * 24 * 3600;
/// How long a link works unless its request says otherwise, and at most. Nothing can withdraw one before.
const TTL_S: (u64, u64) = (600, 3600);
/// Bytes that tell what kind of file it is.
const HEAD: u64 = 16;
/// Branches that are searched for a file at once.
const BRANCHES: usize = 8;
/// Kinds of files that a page may show. None of them can run code in the origin of this server.
const KINDS: [&str; 10] = [
    "application/octet-stream",
    "image/png",
    "image/jpeg",
    "image/gif",
    "image/webp",
    "audio/wav",
    "audio/mpeg",
    "audio/ogg",
    "audio/flac",
    "video/mp4",
];

type Descriptor = [u8; 52];

/// Index of the kind in `KINDS`.
fn kind(head: &[u8]) -> u8 {
    let riff = |form: &[u8]| head.starts_with(b"RIFF") && head.get(8..12) == Some(form);
    match head {
        _ if head.starts_with(b"\x89PNG\r\n\x1a\n") => 1,
        _ if head.starts_with(b"\xff\xd8\xff") => 2,
        _ if head.starts_with(b"GIF8") => 3,
        _ if riff(b"WEBP") => 4,
        _ if riff(b"WAVE") => 5,
        [b'I', b'D', b'3', ..] | [0xff, 0xfb | 0xf3 | 0xf2, ..] => 6,
        _ if head.starts_with(b"OggS") => 7,
        _ if head.starts_with(b"fLaC") => 8,
        _ if head.get(4..8) == Some(b"ftyp") => 9,
        _ => 0,
    }
}

fn length(descriptor: &Descriptor) -> u64 {
    descriptor[44..].iter().rev().fold(0, |length, byte| length << 8 | u64::from(*byte))
}

/// What a link opens, and until when. The project is signed too, but not in here.
#[derive(Debug, PartialEq, Eq)]
struct Ticket {
    expires_at_s: u64,
    kind: u8,
    descriptor: Descriptor,
    /// A version that has the file, which keeps the link working when the branch moves.
    commit: CommitId,
    /// Names the other site whose page asked for the link. Pages of all others may show the file but not read it.
    page: [u8; 32],
}

/// A site as tickets name it. Zeros are no site.
fn site(origin: &str) -> [u8; 32] {
    raw_hash(format!("page {origin}").as_bytes())
}

/// Bytes of a ticket before its signature.
const SIGNED: usize = 8 + 1 + 52 + 32 + 32;

impl Ticket {
    fn signed(store: &StoreId, body: &[u8]) -> Vec<u8> {
        [body, store.0.as_bytes()].concat()
    }

    fn seal(&self, signer: &hmac::Key, store: &StoreId) -> Result<String> {
        let commit = unhex(&self.commit).filter(|commit| commit.len() == 32);
        let commit = commit.ok_or_else(|| runtime("a version without an ID"))?;
        let expires = self.expires_at_s.to_le_bytes();
        let body = [&expires[..], &[self.kind], &self.descriptor, &commit, &self.page].concat();
        let tag = hmac::sign(signer, &Self::signed(store, &body));
        Ok(hex(&[&body, tag.as_ref()].concat()))
    }

    /// `None` for one that this server did not sign for the project, and for one that is over.
    fn open(text: &str, signer: &hmac::Key, store: &StoreId, now_s: u64) -> Option<Self> {
        let bytes = unhex(text)?;
        let (body, tag) = bytes.split_at_checked(SIGNED)?;
        hmac::verify(signer, &Self::signed(store, body), tag).ok()?;
        let expires_at_s = u64::from_le_bytes(body[..8].try_into().ok()?);
        let (descriptor, commit) = (body[9..61].try_into().ok()?, hex(&body[61..93]));
        let page = body[93..].try_into().ok()?;
        (now_s < expires_at_s).then_some(Self { expires_at_s, kind: body[8], descriptor, commit, page })
    }
}

fn signer(server: &Server) -> Result<hmac::Key> {
    server.kek.signer("blob-ticket-v1")
}

impl Task {
    /// Store the bytes that followed the request. Later edits refer to them by their descriptor.
    pub(crate) async fn put_blob(&self, caller: Caller, ask: BlobPutRequest, data: Bytes) -> Result<Answer> {
        if ask.length != data.len() as u64 {
            return Err(invalid(format!("expected a file of {} bytes, but got {}", ask.length, data.len())));
        }
        let (engine, once) = (self.entry.project.engine.clone(), caller.once.clone());
        let ttl_s = ask.ttl_s.unwrap_or(WAIT_S).clamp(1, LONGEST_WAIT_S);
        let uploads = self.server.counts(&self.entry.project.name).map(|counts| counts.upload());
        let work = async move {
            let _upload = uploads;
            let descriptor = engine.put_blob(&caller, data, ttl_s).await?;
            let hash = hex(&descriptor[..32]);
            let receipt = BlobReceipt { descriptor: descriptor.to_vec(), hash, length: ask.length };
            lines(&[Reply::Blob(Box::new(receipt))])
        };
        let work = self.admitted(work);
        Ok(Answer::complete(self.server.repeats.run(once.as_ref(), work).await?))
    }

    /// The first bytes of a file, and a version with it that the caller may read: `at`, or else the newest one of a
    /// branch.
    async fn sought(
        &self,
        caller: &Caller,
        descriptor: &Descriptor,
        at: Option<CommitId>,
    ) -> Result<(CommitId, Vec<u8>)> {
        let head = 0..length(descriptor).min(HEAD);
        if let Some(commit) = at {
            // The caller itself has to see that version.
            let engine = &self.entry.project.engine;
            let data = engine.read_blob(caller, &commit, descriptor, Some(head)).await?;
            return Ok((commit, data.try_collect::<Vec<Bytes>>().await?.concat()));
        }
        let project = &self.entry.project;
        let mut heads = project.engine.branches(caller).await?;
        heads.sort_by_key(|head| head.name != project.branch);
        // A token for some branches may name no version. These are the heads of branches that it may read, and
        // looking at exactly the version that the link gets leaves no moment in which a branch could move.
        let scope = Scope { branches: None, ..Scope::clone(&caller.scope) };
        let reader = &Caller { scope: scope.into(), ..caller.clone() };
        let look = |branch: tl_api::BranchHead| {
            let head = head.clone();
            async move {
                match project.engine.read_blob(reader, &branch.commit, descriptor, Some(head)).await {
                    Ok(data) => {
                        let data: Vec<Bytes> = data.try_collect().await?;
                        Ok(Some((branch.commit, data.concat())))
                    }
                    Err(Error::NotFound(_)) => Ok(None),
                    Err(error) => Err(error),
                }
            }
        };
        let looks = stream::iter(heads.into_iter().map(look)).buffered(BRANCHES);
        let found = looks.try_filter_map(|found| std::future::ready(Ok(found)));
        let found = std::pin::pin!(found).try_next().await?;
        found.ok_or_else(|| Error::NotFound("no branch has this file".into()))
    }

    /// A link to a file.
    pub(crate) async fn sign_blob(
        &self,
        caller: &Caller,
        ask: BlobSignRequest,
        at: Option<CommitId>,
    ) -> Result<Answer> {
        let bad = |_| invalid("this is not the descriptor of a file");
        let descriptor = Descriptor::try_from(ask.descriptor.as_slice()).map_err(bad)?;
        let (commit, head) = self.sought(caller, &descriptor, at).await?;
        let expires_at_s = now_s() + ask.ttl_s.unwrap_or(TTL_S.0).clamp(1, TTL_S.1);
        let ticket = Ticket {
            expires_at_s,
            kind: kind(&head),
            descriptor,
            commit,
            page: self.page.as_deref().map_or([0; 32], site),
        };
        Answer::one(Reply::SignedMedia(Box::new(SignedMedia {
            ticket: ticket.seal(&signer(&self.server)?, &self.entry.project.store)?,
            length: length(&descriptor),
            expires_at_s,
        })))
    }
}

/// The part of a file that a request wants, or `None` for all of it. `Err` if the file has no such part. Forms
/// that this does not know count as none, as HTTP has it.
fn part(headers: &HeaderMap, size: u64) -> std::result::Result<Option<Range<u64>>, ()> {
    let asked = headers.get("range").and_then(|range| range.to_str().ok()?.strip_prefix("bytes="));
    let Some((first, last)) = asked.and_then(|asked| asked.split_once('-')) else { return Ok(None) };
    let range = match (first.parse::<u64>(), last.parse::<u64>()) {
        (Ok(first), Ok(last)) if first <= last => first..last.saturating_add(1).min(size),
        (Ok(first), Err(_)) if last.is_empty() => first..size,
        (Err(_), Ok(count)) if first.is_empty() => size.saturating_sub(count)..size,
        _ => return Ok(None),
    };
    if range.start < range.end { Ok(Some(range)) } else { Err(()) }
}

/// `GET /v1/<project>/File/<ticket>`. The ticket is the permission, so that `<img>` and `<audio>` can use it.
pub(crate) async fn serve(
    server: &Arc<Server>,
    project: &str,
    ticket: &str,
    request: Request<Incoming>,
) -> std::result::Result<Response<Body>, Refusal> {
    let slot = server.projects.get(project).map(|kept| kept.slot.clone());
    if let Some(Slot::Listed(listed)) = &slot
        && request.method() == Method::GET
        && unhex(ticket).is_some()
    {
        // Its owner signed it with a key that this server does not have. Only somebody who may enter wakes the
        // owner, and no image on a page of another site.
        let origin = request.headers().get("origin").cloned();
        return match server.find(project, request.headers(), Way::of(&request)).await {
            Ok((_, known)) => {
                let route = format!("File/{ticket}");
                let mut response = forward(server, listed, &known, &route, request).await?;
                // The token of the request names this site.
                if let Some(origin) = origin {
                    readable(&mut response, origin);
                }
                Ok(response)
            }
            Err(refusal) => {
                drain(request.into_body()).await;
                Err(refusal)
            }
        };
    }
    let (parts, body) = request.into_parts();
    drain(body).await;
    let Some(Slot::Open(project)) = slot else { return Err(Refusal::Unknown) };
    if parts.method != Method::GET {
        return Err(invalid("expected GET").into());
    }
    let ticket = Ticket::open(ticket, &signer(server)?, &project.store, now_s()).ok_or(Refusal::Unknown)?;
    let _admitted = server.enter(&project.name)?;
    let size = length(&ticket.descriptor);
    let Ok(part) = part(&parts.headers, size) else {
        let mut response = plain(416, "text/plain", "");
        response.headers_mut().insert("content-range", format!("bytes */{size}").parse().map_err(runtime)?);
        return Ok(response);
    };
    // Whoever got the ticket was allowed to read the file at this version.
    let caller = Caller::unlimited("ticket", project.store.clone());
    let data = project.engine.read_blob(&caller, &ticket.commit, &ticket.descriptor, part.clone()).await?;
    let kind = KINDS.get(usize::from(ticket.kind)).copied().unwrap_or(KINDS[0]);
    let mut response = streamed(kind, data);
    let headers = response.headers_mut();
    headers.insert("accept-ranges", "bytes".parse().map_err(runtime)?);
    let sent = part.as_ref().map_or(size, |part| part.end - part.start);
    headers.insert("content-length", sent.into());
    if let Some(Range { start, end }) = part {
        headers
            .insert("content-range", format!("bytes {start}-{}/{size}", end - 1).parse().map_err(runtime)?);
        *response.status_mut() = StatusCode::PARTIAL_CONTENT;
    }
    let origin = parts.headers.get("origin");
    if let Some(origin) = origin.filter(|origin| origin.to_str().is_ok_and(|text| site(text) == ticket.page))
    {
        readable(&mut response, origin.clone());
    }
    Ok(response)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sealing::Kek;

    #[test]
    fn a_ticket_opens_one_file_of_one_project_until_it_is_over() {
        let signer = |key| Kek::new(&[key; 32]).signer("blob-ticket-v1").unwrap();
        let (store, now) = (StoreId("a".into()), 1000);
        let ticket = || Ticket {
            expires_at_s: now + 1,
            kind: 1,
            descriptor: [3; 52],
            commit: "ab".repeat(32),
            page: site("https://a.com"),
        };
        let text = ticket().seal(&signer(1), &store).unwrap();
        assert_eq!(Ticket::open(&text, &signer(1), &store, now), Some(ticket()));
        assert_eq!(Ticket::open(&text, &signer(1), &store, now + 1), None, "it is over");
        assert_eq!(Ticket::open(&text, &signer(1), &StoreId("b".into()), now), None, "another project");
        assert_eq!(Ticket::open(&text, &signer(2), &store, now), None, "another key");
        for at in 0..text.len() / 2 {
            let mut bytes = unhex(&text).unwrap();
            bytes[at] ^= 1;
            assert_eq!(Ticket::open(&hex(&bytes), &signer(1), &store, now), None, "byte {at}");
        }
        for cut in ["", "zz", &text[..SIGNED * 2], &text[2..]] {
            assert_eq!(Ticket::open(cut, &signer(1), &store, now), None);
        }
    }

    #[test]
    fn parts_of_a_file() {
        let of =
            |range: &str| part(&HeaderMap::from_iter([(hyper::header::RANGE, range.parse().unwrap())]), 10);
        assert_eq!(part(&HeaderMap::new(), 10), Ok(None));
        for (range, found) in [("0-3", 0..4), ("8-99", 8..10), ("4-", 4..10), ("-3", 7..10), ("-99", 0..10)] {
            assert_eq!(of(&format!("bytes={range}")), Ok(Some(found)), "{range}");
        }
        for beyond in ["bytes=10-", "bytes=10-12", "bytes=-0"] {
            assert_eq!(of(beyond), Err(()), "{beyond}");
        }
        for unknown in ["bytes=3-1", "bytes=0-1,4-5", "lines=0-1", "bytes=-"] {
            assert_eq!(of(unknown), Ok(None), "{unknown}");
        }
    }

    #[test]
    fn only_harmless_kinds_have_a_name() {
        assert_eq!(KINDS[usize::from(kind(b"\x89PNG\r\n\x1a\n...."))], "image/png");
        assert_eq!(KINDS[usize::from(kind(b"RIFF....WAVEfmt "))], "audio/wav");
        for other in [&b"<html><script>"[..], b"<svg onload=", b"", b"RIFF"] {
            assert_eq!(kind(other), 0);
        }
    }
}
