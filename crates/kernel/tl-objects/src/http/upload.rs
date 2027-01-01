//! Uploads, and whether an object that is there already has the same content.
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use bytes::Bytes;
use futures_util::TryStreamExt;
use reqwest::{Method, Response, StatusCode};
use tl_core::{Digest, Result, runtime};
use tl_types::CasToken;

use super::HttpObjects;
use super::answer::{patience, token, unexpected};
use crate::Payload;
use crate::keys::check_key;
use crate::pieces::exactly;

/// Largest stream that is kept in memory, so that it can be sent again.
const RESENT: u64 = 32 << 20;
/// Content is hashed in pieces of this size, however it was cut when it came.
const PIECE: usize = 64 << 10;

/// Tells content from other content of the same length while it passes by.
pub(super) struct Content {
    digest: Digest,
    piece: Vec<u8>,
    len: u64,
}

impl Content {
    fn new() -> Self {
        Self { digest: Digest::new("object content"), piece: Vec::with_capacity(PIECE), len: 0 }
    }

    fn add(&mut self, mut part: &[u8]) {
        self.len += part.len() as u64;
        while !part.is_empty() {
            let (now, later) = part.split_at(part.len().min(PIECE - self.piece.len()));
            self.piece.extend_from_slice(now);
            if self.piece.len() == PIECE {
                self.digest.add(&self.piece);
                self.piece.clear();
            }
            part = later;
        }
    }

    fn finish(mut self) -> String {
        self.digest.add(&self.piece);
        self.digest.finish()
    }
}

/// What was sent, to compare it with what is there.
pub(super) enum Sent {
    Whole(Bytes),
    /// What the connection took of a stream.
    Passed(Arc<Mutex<Content>>),
}

fn lock(content: &Mutex<Content>) -> MutexGuard<'_, Content> {
    content.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Sent {
    /// The hash of all `len` bytes, or `None` if the server answered before they were sent.
    fn hash(self, len: u64) -> Option<String> {
        let content = match self {
            Self::Whole(data) => {
                let mut content = Content::new();
                content.add(&data);
                content
            }
            Self::Passed(content) => std::mem::replace(&mut *lock(&content), Content::new()),
        };
        (content.len == len).then(|| content.finish())
    }
}

impl HttpObjects {
    pub(super) async fn upload(
        &self,
        key: &str,
        data: Payload,
        condition: Option<(&str, &str)>,
    ) -> Result<(Response, Sent)> {
        check_key(key)?;
        let request = || {
            let request = self.request(Method::PUT, key);
            match condition {
                Some((name, value)) => request.header(name, value),
                None => request,
            }
        };
        match data {
            Payload::Stream { len, stream } if len > RESENT => {
                let content = Arc::new(Mutex::new(Content::new()));
                let passed = content.clone();
                let parts = exactly(len, stream).inspect_ok(move |part| lock(&passed).add(part));
                let request = request().header("content-length", len).body(reqwest::Body::wrap_stream(parts));
                // What was read of the stream is gone, so there is no second attempt.
                Ok((self.once(key, patience(len), request).await??, Sent::Passed(content)))
            }
            small => {
                let data = small.into_bytes().await?;
                let patience = patience(data.len() as u64);
                let reply = self.send(key, patience, || request().body(data.clone())).await?;
                Ok((reply, Sent::Whole(data)))
            }
        }
    }

    /// Write an object under a condition, or return `None` if that does not hold.
    pub(super) async fn swap(
        &self,
        key: &str,
        data: Payload,
        condition: (&str, &str),
    ) -> Result<Option<CasToken>> {
        let (reply, _) = self.upload(key, data, Some(condition)).await?;
        match reply.status() {
            StatusCode::NO_CONTENT => {
                let unnamed = || runtime(format!("{key}: the server named no new version"));
                token(&reply).map(Some).ok_or_else(unnamed)
            }
            StatusCode::PRECONDITION_FAILED => Ok(None),
            status => Err(unexpected(key, status)),
        }
    }

    /// The version of the stored object if it has exactly the `len` bytes that were sent.
    pub(super) async fn stored(&self, key: &str, len: u64, sent: Sent) -> Result<Option<CasToken>> {
        let Some(mine) = sent.hash(len) else { return Ok(None) };
        let Some(mut body) = self.open(key, None, None, len).await? else { return Ok(None) };
        if body.left != len {
            return Ok(None);
        }
        let (version, mut there) = (token(&body.reply).unwrap_or_default(), Content::new());
        while let Some(part) = body.next().await? {
            there.add(&part);
        }
        Ok((there.len == len && there.finish() == mine).then_some(version))
    }
}
