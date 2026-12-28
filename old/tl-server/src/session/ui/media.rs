//! A ticket names bytes already selected under one principal's read grant.
//! It is never a user-supplied storage descriptor or a filesystem path.
use http_body_util::Full;
use hyper::{Response, body::Bytes};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex, OnceLock},
    time::{SystemTime, UNIX_EPOCH},
};
use tl_core::{Result, invalid, runtime};
use tl_store::MediaReader;

const MAX_TICKETS: usize = 4096;
const MAX_TTL_S: u64 = 86_400;

fn now_s() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_secs())
}

fn mime(data: &[u8]) -> Option<&'static str> {
    Some(match data {
        [137, 80, 78, 71, 13, 10, 26, 10, ..] => "image/png",
        [255, 216, 255, ..] => "image/jpeg",
        _ if data.starts_with(b"GIF8") => "image/gif",
        _ if data.starts_with(b"RIFF") && data.get(8..12) == Some(b"WAVE") => "audio/wav",
        _ if data.starts_with(b"RIFF") && data.get(8..12) == Some(b"WEBP") => "image/webp",
        _ if data.starts_with(b"ID3") => "audio/mpeg",
        _ if data.starts_with(b"fLaC") => "audio/flac",
        _ if data.starts_with(b"OggS") => "audio/ogg",
        _ if data.get(4..8) == Some(b"ftyp") => "video/mp4",
        _ => return None,
    })
}

struct Clip {
    principal: String,
    ticket: String,
    mime: OnceLock<&'static str>,
    length: u64,
    read: MediaReader,
    expires_at_s: u64,
}

impl Clip {
    fn is_expired(&self, now: u64) -> bool {
        now >= self.expires_at_s
    }

    fn matches_principal(&self, principal: Option<&str>) -> bool {
        match principal {
            Some(p) => self.principal.is_empty() || self.principal == p,
            None => self.principal.is_empty(),
        }
    }
}

#[derive(Default)]
pub struct Media(Mutex<VecDeque<Arc<Clip>>>);

impl Media {
    /// Issue an opaque, random, short-lived HTTP Range playback ticket for a
    /// pre-authorized `MediaReader`. Passing `principal = ""` produces a blind
    /// capability ticket suitable for `<audio>`/`<video>` playback without
    /// leaking filenames, table names, or model metadata.
    pub fn sign_reader(
        &self,
        principal: &str,
        length: u64,
        read: MediaReader,
        ttl_s: u64,
    ) -> Result<tl_api::SignedMedia> {
        if ttl_s > MAX_TTL_S {
            return Err(invalid("media ticket TTL exceeds 24 hours"));
        }
        let now = now_s();
        let expires_at_s = now.saturating_add(ttl_s);
        let ticket = crate::identity::token()?;
        let mut clips = self.0.lock().map_err(runtime)?;
        clips.retain(|c| !c.is_expired(now));
        while clips.len() >= MAX_TICKETS {
            clips.pop_front();
        }
        clips.push_back(Arc::new(Clip {
            principal: principal.into(),
            ticket: ticket.clone(),
            mime: OnceLock::new(),
            length,
            read,
            expires_at_s,
        }));
        Ok(tl_api::SignedMedia { ticket, length, expires_at_s })
    }

    /// Serve one range, or the first of a file without one. Returns `Ok(None)` when missing, expired, or out of range.
    pub async fn range_blind(
        &self,
        principal: Option<&str>,
        ticket: &str,
        request: &str,
    ) -> Result<Option<Response<Full<Bytes>>>> {
        let now = now_s();
        let clip = {
            let mut clips = self.0.lock().map_err(runtime)?;
            clips.retain(|c| !c.is_expired(now));
            clips.iter().find(|c| c.ticket == ticket && c.matches_principal(principal)).cloned()
        };
        let Some(clip) = clip else {
            return Ok(None);
        };
        let len = clip.length;
        let (status, start, end) = if request.is_empty() {
            if len == 0 {
                return Response::builder()
                    .status(200)
                    .header("content-type", "application/octet-stream")
                    .header("cache-control", "no-store")
                    .header("x-content-type-options", "nosniff")
                    .header("accept-ranges", "bytes")
                    .body(Full::new(Bytes::new()))
                    .map(Some)
                    .map_err(runtime);
            }
            let end = (len - 1).min((1 << 20) - 1);
            let status = if end + 1 == len { 200 } else { 206 };
            (status, 0, end)
        } else {
            let Some((start, end)) = requested(request, len) else {
                return Ok(None);
            };
            (206, start, end)
        };
        let byte_range = start..end + 1;
        let data = match &clip.read {
            MediaReader::Local(read) => read(byte_range).await?,
            MediaReader::Joined(_) => return Err(runtime("only a SQL node reads this file")),
        };
        if data.len() as u64 != end + 1 - start {
            return Err(runtime("incomplete media range"));
        }
        if start == 0
            && let Some(kind) = mime(&data)
        {
            let _ = clip.mime.set(kind);
        }
        let mut builder = Response::builder()
            .status(status)
            .header("content-type", clip.mime.get().copied().unwrap_or("application/octet-stream"))
            .header("cache-control", "no-store")
            .header("x-content-type-options", "nosniff")
            .header("accept-ranges", "bytes");
        if status == 206 {
            builder = builder.header("content-range", format!("bytes {start}-{end}/{len}"));
        }
        builder.body(Full::new(data)).map(Some).map_err(runtime)
    }
}

fn requested(request: &str, length: u64) -> Option<(u64, u64)> {
    let (first, last) = request.strip_prefix("bytes=")?.split_once('-')?;
    let limit = length.checked_sub(1)?;
    let start = first.parse::<u64>().ok()?;
    let end = if last.is_empty() { limit } else { last.parse::<u64>().ok()?.min(limit) };
    (start <= end).then(|| (start, end.min(start.saturating_add((1 << 20) - 1))))
}
