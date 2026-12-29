//! Ordered payloads over one stream, bounded by the credit that its receiver grants and returns.
use std::future::poll_fn;
use std::pin::pin;
use std::task::Poll;

use bytes::{Bytes, BytesMut};
use tl_core::{Error, Result, invalid, runtime};

use super::frame::{
    Fragment, MAX_FRAGMENT, read_credit, read_fragment, send_control, send_credit, send_fragment,
};
use super::stream::{Broken, Reader, SendStream, Wire, lost};
use crate::credit::{Credit, CreditWindow};
use crate::payload::{MAX_PAYLOAD, PayloadRef, SpoolFrame};

/// A payload larger than its window travels alone, up to this size. Consumers with many producers split
/// their window, and the parts may be smaller than an ordinary batch.
const MAX_ALONE: u64 = 64 << 20;

/// The largest payload that a stream with this window carries. Larger ones are sent as a stored extent.
pub(crate) fn largest(window: Credit) -> u64 {
    window.bytes.clamp(MAX_ALONE, MAX_PAYLOAD)
}

pub(crate) struct Sender {
    out: SendStream,
    back: Reader,
    window: CreditWindow,
    /// The receiver is done with every payload before this one.
    confirmed: u64,
    /// Every payload before this one was sent.
    sent: u64,
}

impl Sender {
    /// The receiver asked for payload `next` and later ones.
    pub fn new(out: SendStream, back: Reader, granted: Credit, next: u64) -> Result<Self> {
        Ok(Self { out, back, window: CreditWindow::new(granted)?, confirmed: next, sent: next })
    }

    pub fn confirmed(&self) -> u64 {
        self.confirmed
    }

    /// Wait until the receiver returns some credit. Cancel-safe.
    pub async fn returned(&mut self) -> Wire<()> {
        let (next, credit) = read_credit(&mut self.back).await?;
        if !(self.confirmed..=self.sent).contains(&next) {
            return Err(runtime("the peer confirmed a payload that it was not sent").into());
        }
        self.window.give(credit)?;
        self.confirmed = next;
        Ok(())
    }

    pub async fn send(&mut self, frame: &SpoolFrame) -> Wire<()> {
        if matches!(frame.payload, PayloadRef::Cuda(_)) {
            return Err(runtime("a CUDA IPC handle is valid on its own host only").into());
        }
        let (form, mut data) = frame.payload.encode()?;
        let total = data.len() as u64;
        if total > largest(self.window.limit()) {
            return Err(invalid(format!("a payload of {total} bytes must be stored, not sent")).into());
        }
        // The receiver holds all fragments until the last one, so the payload takes its credit at once.
        while !self.window.take(self.window.cost(total)) {
            self.returned().await?;
        }
        loop {
            let part = data.split_to(MAX_FRAGMENT.min(data.len()));
            let fragment = Fragment { form, last: frame.last, seq: frame.seq, len: part.len(), total };
            if data.is_empty() {
                self.sent = frame.seq + 1;
            }
            send_fragment(&mut self.out, fragment, part).await?;
            if data.is_empty() {
                return Ok(());
            }
        }
    }

    /// End the stream with an error that a new connection cannot fix.
    pub async fn fail(mut self, error: Error) -> Wire<()> {
        send_control(&mut self.out, &error).await?;
        self.out.finish()
    }

    /// End the stream after the receiver confirmed everything before `end`.
    pub async fn finish(mut self, end: u64) -> Wire<()> {
        while self.confirmed < end {
            self.returned().await?;
        }
        self.out.finish()
    }
}

pub(crate) struct Receiver {
    input: Reader,
    back: SendStream,
    window: CreditWindow,
    /// Consumed and not returned yet.
    owed: Credit,
    /// The payload that the caller works on. Asking for the next one releases it.
    held: Credit,
    next: u64,
    /// A header whose bytes have not arrived.
    fragment: Option<Fragment>,
    /// The payload in `parts`, as its first fragment described it, and its credit.
    partial: Option<(Fragment, Credit)>,
    parts: BytesMut,
    ended: bool,
}

impl Receiver {
    pub fn new(input: Reader, back: SendStream, granted: Credit, next: u64) -> Result<Self> {
        Ok(Self {
            input,
            back,
            window: CreditWindow::new(granted)?,
            owed: Credit::default(),
            held: Credit::default(),
            next,
            fragment: None,
            partial: None,
            parts: BytesMut::new(),
            ended: false,
        })
    }

    /// The next payload, or `None` once the last one is released. A stream that ends without a last
    /// payload is broken.
    pub async fn recv(&mut self) -> Wire<Option<SpoolFrame>> {
        self.owed.add(std::mem::take(&mut self.held));
        if self.ended {
            // Everything arrived, so a connection that fails now costs nothing.
            let _ = self.repay().await.and_then(|()| self.back.finish());
            return Ok(None);
        }
        let (owed, limit) = (self.owed, self.window.limit());
        // In a busy stream, credit returns in large steps.
        if owed.frames.saturating_mul(4) >= limit.frames || owed.bytes.saturating_mul(4) >= limit.bytes {
            self.repay().await?;
        }
        loop {
            let ready = {
                let mut fragment = pin!(self.fragment());
                poll_fn(|cx| {
                    Poll::Ready(match fragment.as_mut().poll(cx) {
                        Poll::Ready(done) => Some(done),
                        Poll::Pending => None,
                    })
                })
                .await
            };
            let done = match ready {
                Some(done) => done,
                None => {
                    // The sender may be waiting for exactly what is owed.
                    self.repay().await?;
                    self.fragment().await
                }
            };
            if let Some(frame) = done.map_err(interrupted)? {
                self.ended = frame.last;
                return Ok(Some(frame));
            }
        }
    }

    /// Read one fragment, and return the payload that it completes. Cancel-safe.
    async fn fragment(&mut self) -> Wire<Option<SpoolFrame>> {
        let fragment = match self.fragment {
            Some(fragment) => fragment,
            None => {
                let fragment = read_fragment(&mut self.input).await?;
                let fragment = fragment.ok_or_else(|| lost("the stream ends before its last frame"))?;
                let credit = self.admit(&fragment)?;
                self.partial = Some((fragment, credit));
                *self.fragment.insert(fragment)
            }
        };
        let data = self.input.exact(fragment.len).await?;
        let data = data.ok_or_else(|| lost("the stream ends inside a frame"))?;
        self.fragment = None;
        if ((self.parts.len() + data.len()) as u64) < fragment.total {
            // Memory grows with what arrived. The announced total may never come.
            self.parts.extend_from_slice(&data);
            return Ok(None);
        }
        self.held = self.partial.take().map_or(Credit::default(), |(_, credit)| credit);
        self.next += 1;
        let payload = PayloadRef::decode(fragment.form, self.assemble(data))?;
        Ok(Some(SpoolFrame { seq: fragment.seq, payload, last: fragment.last }))
    }

    /// Check a fragment before its bytes are read. The first one of a payload pays for all of it.
    fn admit(&mut self, fragment: &Fragment) -> Result<Credit> {
        let Fragment { seq, len, total, .. } = *fragment;
        let credit = match self.partial {
            Some((first, credit)) => (Fragment { len: first.len, ..*fragment } == first).then_some(credit),
            None if total <= largest(self.window.limit()) => {
                let credit = self.window.cost(total);
                self.window.take(credit).then_some(credit)
            }
            None => None,
        };
        let rest = total.saturating_sub(self.parts.len() as u64);
        let fits = len as u64 <= rest && (len > 0 || total == 0);
        let broken = || runtime("the peer broke the order or the credit of a stream");
        credit.filter(|_| fits && seq == self.next).ok_or_else(broken)
    }

    fn assemble(&mut self, data: Bytes) -> Bytes {
        if self.parts.is_empty() {
            return data;
        }
        self.parts.extend_from_slice(&data);
        std::mem::take(&mut self.parts).freeze()
    }

    /// Return all credit that is owed, and confirm what it was for.
    async fn repay(&mut self) -> Wire<()> {
        let owed = std::mem::take(&mut self.owed);
        if owed.frames == 0 {
            return Ok(());
        }
        self.window.give(owed)?;
        send_credit(&mut self.back, self.next, owed).await
    }
}

/// A producer that goes away has not finished, whatever the reason.
fn interrupted(broken: Broken) -> Broken {
    match broken {
        Broken::Cancelled => lost("the peer closed the stream"),
        broken => broken,
    }
}
