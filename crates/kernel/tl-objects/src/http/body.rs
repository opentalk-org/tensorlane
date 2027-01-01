//! Answers of a server, which are checked against what was asked.
use std::ops::Range;

use bytes::{Bytes, BytesMut};
use reqwest::Response;
use tl_core::{Error, Result, runtime};
use tokio::time::timeout;

use super::SILENCE;

pub(super) const PAST: &str = "byte range past the end";
/// Most memory that is taken for an answer before any of it is there.
const ROOM: u64 = 4 << 20;

/// The part of the object that an answer has, and the size of the whole.
pub(super) fn content_range(reply: &Response) -> Option<(Range<u64>, u64)> {
    let text = reply.headers().get("content-range")?.to_str().ok()?;
    let (part, size) = text.strip_prefix("bytes ")?.split_once('/')?;
    let size = size.parse().ok()?;
    let (first, last) = part.split_once('-')?;
    let (start, end) = (first.parse().ok()?, last.parse::<u64>().ok()?.checked_add(1)?);
    (start < end && end <= size).then_some((start..end, size))
}

/// Content that is checked while it comes. No byte beyond the expected ones is ever handed on.
pub(super) struct Body {
    pub reply: Response,
    pub key: String,
    /// Bytes that may still come.
    pub left: u64,
    /// Whether all of them have to.
    pub exact: bool,
}

impl Body {
    pub async fn next(&mut self) -> Result<Option<Bytes>> {
        let part = timeout(SILENCE, self.reply.chunk()).await;
        let part =
            part.map_err(|_| runtime(format!("{}: the answer stopped coming", self.key)))?.map_err(cut)?;
        let len = part.as_ref().map_or(0, |part| part.len() as u64);
        self.left = self
            .left
            .checked_sub(len)
            .ok_or_else(|| runtime(format!("{}: the answer is longer than it may be", self.key)))?;
        if part.is_none() && self.exact && self.left > 0 {
            return Err(runtime(format!("{}: the answer ended too early", self.key)));
        }
        Ok(part)
    }

    pub async fn collect(mut self) -> Result<Bytes> {
        // The length is only what the server claims, so more room than this waits for the bytes themselves.
        let room = if self.exact { self.left.min(ROOM) } else { 0 };
        let mut all = BytesMut::with_capacity(room as usize);
        while let Some(part) = self.next().await? {
            all.extend_from_slice(&part);
        }
        Ok(all.freeze())
    }
}

fn cut(error: reqwest::Error) -> Error {
    runtime(format!("the answer of the server was cut short: {}", error.without_url()))
}
