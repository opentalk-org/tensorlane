//! One record per request, written when its response body finishes (or is cut). Times are
//! microseconds since the Unix epoch so the harness can align them with its own clock.
use bytes::Bytes;
use http_body_util::BodyExt;
use hyper::body::{Body, Frame, SizeHint};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{SystemTime, UNIX_EPOCH};

pub fn now_us() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_micros() as u64)
}

#[derive(Clone, Default)]
pub struct Record {
    pub op: &'static str,
    pub method: String,
    pub class: String,
    pub key: String,
    pub status: u16,
    pub bytes_in: u64,
    pub bytes_out: u64,
    pub range: bool,
    pub conn: u64,
    pub start_us: u64,
    pub first_byte_us: u64,
    pub end_us: u64,
    pub fault: &'static str,
}

impl Record {
    pub fn json(&self) -> serde_json::Value {
        serde_json::json!({
            "op": self.op, "method": self.method, "class": self.class, "key": self.key, "status": self.status,
            "bytes_in": self.bytes_in, "bytes_out": self.bytes_out, "range": self.range,
            "conn": self.conn, "start_us": self.start_us, "first_byte_us": self.first_byte_us,
            "end_us": self.end_us, "fault": self.fault,
        })
    }
}

pub type Log = Arc<Mutex<Vec<Record>>>;

/// Streams a buffered body in bounded frames. `cut` closes the connection mid-body after that
/// many bytes (the mid-body reset fault). The record is logged exactly once, at the end.
pub struct Sent {
    data: Bytes,
    sent: usize,
    cut: Option<usize>,
    record: Option<Record>,
    log: Log,
}

const FRAME: usize = 256 << 10;

impl Sent {
    pub fn new(data: Bytes, cut: Option<usize>, record: Record, log: Log) -> Self {
        Self { data, sent: 0, cut, record: Some(record), log }
    }

    fn finish(&mut self) {
        if let Some(mut r) = self.record.take() {
            r.bytes_out = self.sent as u64;
            r.end_us = now_us();
            self.log.lock().unwrap().push(r);
        }
    }
}

impl Body for Sent {
    type Data = Bytes;
    type Error = std::io::Error;

    fn poll_frame(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        let limit = self.cut.unwrap_or(usize::MAX).min(self.data.len());
        if self.sent >= limit {
            self.finish();
            if self.sent < self.data.len() {
                return Poll::Ready(Some(Err(std::io::Error::other("injected reset"))));
            }
            return Poll::Ready(None);
        }
        let end = (self.sent + FRAME).min(limit);
        let chunk = self.data.slice(self.sent..end);
        self.sent = end;
        Poll::Ready(Some(Ok(Frame::data(chunk))))
    }

    fn is_end_stream(&self) -> bool {
        self.data.is_empty() && self.record.is_none()
    }

    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact((self.data.len() - self.sent) as u64)
    }
}

impl Drop for Sent {
    fn drop(&mut self) {
        // A client that hangs up mid-body still leaves a record.
        self.finish();
    }
}

/// Reads a request body completely; `cut` aborts after that many bytes (reset fault).
pub async fn receive(body: hyper::body::Incoming, cut: Option<usize>) -> Result<Bytes, std::io::Error> {
    let Some(cut) = cut else {
        return body.collect().await.map(|b| b.to_bytes()).map_err(std::io::Error::other);
    };
    let mut body = body;
    let mut seen = 0;
    while let Some(frame) = body.frame().await {
        if let Ok(data) = frame.map_err(std::io::Error::other)?.into_data() {
            seen += data.len();
            if seen >= cut {
                return Err(std::io::Error::other("injected reset"));
            }
        }
    }
    Err(std::io::Error::other("injected reset before body end"))
}
