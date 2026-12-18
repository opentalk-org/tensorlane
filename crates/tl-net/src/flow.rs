//! One window per direction. A queued frame, a socket write and a borrowed
//! receive buffer all consume the same reservation, never three windows.
use super::{Carrier, Credit, PeerStream};
use bytes::BytesMut;
use std::collections::VecDeque;
use std::ops::Deref;
use std::sync::{Arc, Mutex};
use tl_core::{Error, Result, invalid, runtime};
use tokio::sync::Notify;

pub(crate) struct Direction<T> {
    pub queue: VecDeque<(T, u64)>,
    pub free: Credit,
    pub finished: bool,
    pub waiting_send: bool,
    pub waiting_read: bool,
}

pub(crate) struct State<T> {
    pub sides: [Direction<T>; 2],
    pub error: Option<Error>,
    pub detached: bool,
    pub released: Credit,
    pub sent: Credit,
    pub pool: Vec<BytesMut>,
    pub pooled: u64,
}

pub(crate) struct Writer<T> {
    pub wake: Arc<crate::wire::Ready>,
    pub index: usize,
    pub recycle: fn(T) -> Option<BytesMut>,
}

pub(crate) struct Link<T> {
    pub window: Credit,
    pub state: Mutex<State<T>>,
    pub ready: [Notify; 2],
    pub space: [Notify; 2],
    pub writer: Option<Writer<T>>,
}

impl<T> Link<T> {
    pub fn new(window: Credit, writer: Option<Writer<T>>) -> Result<Arc<Self>> {
        if window.frames == 0 || window.bytes == 0 {
            return Err(invalid("transport window requires frame and byte credit"));
        }
        let sides = std::array::from_fn(|_| Direction {
            queue: VecDeque::new(),
            free: window,
            finished: false,
            waiting_send: false,
            waiting_read: false,
        });
        Ok(Arc::new(Self {
            window,
            state: Mutex::new(State {
                sides,
                error: None,
                detached: false,
                released: Credit::default(),
                sent: Credit::default(),
                pool: Vec::new(),
                pooled: 0,
            }),
            ready: Default::default(),
            space: Default::default(),
            writer,
        }))
    }

    pub fn wake_writer(&self) {
        if let Some(writer) = &self.writer {
            writer.wake.push(writer.index);
        }
    }

    pub fn interrupt(&self, error: Error) {
        self.stop(error, true);
    }

    pub fn abort(&self, error: Error) {
        self.stop(error, false);
    }

    fn stop(&self, error: Error, preserve_eof: bool) {
        let mut state = self.state.lock().unwrap();
        if state.error.is_some() {
            return;
        }
        state.error = Some(error);
        // Drop user values outside the mutex.
        let discarded = state.sides.each_mut().map(|side| {
            if preserve_eof && side.finished {
                None
            } else {
                side.finished = false;
                Some(std::mem::take(&mut side.queue))
            }
        });
        drop(state);
        for signal in self.ready.iter().chain(&self.space) {
            signal.notify_waiters();
        }
        self.wake_writer();
        if let Some(writer) = &self.writer {
            writer.wake.cancelled.notify_one();
        }
        drop(discarded);
    }
}

/// Credit follows the actual receive buffer, including while held by a slow consumer.
pub struct Received<T> {
    value: Option<T>,
    link: Arc<Link<T>>,
    side: usize,
    size: u64,
}

impl<T> Deref for Received<T> {
    type Target = T;
    fn deref(&self) -> &T {
        self.value.as_ref().unwrap()
    }
}

impl<T> Drop for Received<T> {
    fn drop(&mut self) {
        let value = self.value.take().unwrap();
        if let Some(writer) = &self.link.writer {
            let buffer = (writer.recycle)(value);
            let mut state = self.link.state.lock().unwrap();
            if let Some(buffer) = buffer {
                state.pooled += self.size;
                state.pool.push(buffer);
            }
            // The peer can only spend this credit once the writer advertises it.
            let wake = state.released.frames == 0;
            state.released.frames += 1;
            state.released.bytes += self.size;
            drop(state);
            if wake {
                self.link.wake_writer();
            }
        } else {
            drop(value);
            let mut state = self.link.state.lock().unwrap();
            let side = &mut state.sides[self.side];
            let free = &mut side.free;
            free.frames += 1;
            free.bytes += self.size;
            if !std::mem::take(&mut side.waiting_send) {
                return;
            }
            drop(state);
            self.link.space[self.side].notify_waiters();
        }
    }
}

/// One full-duplex stream. Share with Arc to send and receive concurrently.
pub struct Channel<T> {
    pub(crate) link: Arc<Link<T>>,
    pub(crate) side: usize,
    pub(crate) carrier: Carrier,
    pub(crate) measure: fn(&T) -> Result<u64>,
}

/// Move native values directly, without a task, codec or socket. The caller
/// supplies the resident byte cost, including any external buffers.
pub fn in_process<T: Send>(
    window: Credit,
    measure: fn(&T) -> Result<u64>,
) -> Result<(Channel<T>, Channel<T>)> {
    let link = Link::new(window, None)?;
    let endpoint = |side| Channel { link: link.clone(), side, carrier: Carrier::InProcess, measure };
    Ok((endpoint(0), endpoint(1)))
}

impl<T> Drop for Channel<T> {
    fn drop(&mut self) {
        let mut state = self.link.state.lock().unwrap();
        if !state.sides[self.side].finished {
            drop(state);
            self.link.abort(runtime("peer dropped the stream before finish"));
        } else {
            state.detached = true;
            drop(state);
            self.link.wake_writer();
            self.link.space[1 - self.side].notify_waiters();
        }
    }
}

impl<T: Send> PeerStream for Channel<T> {
    type Frame = T;
    fn carrier(&self) -> Carrier {
        self.carrier
    }

    async fn send(&self, frame: T) -> Result<()> {
        let size = (self.measure)(&frame)?;
        if size > self.link.window.bytes {
            return Err(invalid("frame exceeds stream byte window"));
        }
        loop {
            let space = {
                let mut state = self.link.state.lock().unwrap();
                if let Some(error) = &state.error {
                    return Err(error.clone());
                }
                if state.detached || state.sides[self.side].finished {
                    return Err(runtime("send on closed stream"));
                }
                let side = &mut state.sides[self.side];
                if side.free.reserve(size) {
                    let wake = side.queue.is_empty();
                    let waiting = std::mem::take(&mut side.waiting_read);
                    side.queue.push_back((frame, size));
                    drop(state);
                    if waiting {
                        self.link.ready[self.side].notify_waiters();
                    } else if wake {
                        self.link.wake_writer();
                    }
                    return Ok(());
                }
                side.waiting_send = true;
                self.link.space[self.side].notified()
            };
            space.await;
        }
    }

    async fn receive(&self) -> Result<Option<Received<T>>> {
        let index = 1 - self.side;
        loop {
            let ready = {
                let mut state = self.link.state.lock().unwrap();
                if let Some(error) = &state.error
                    && !state.sides[index].finished
                {
                    return Err(error.clone());
                }
                let side = &mut state.sides[index];
                if let Some((value, size)) = side.queue.pop_front() {
                    return Ok(Some(Received {
                        value: Some(value),
                        link: self.link.clone(),
                        side: index,
                        size,
                    }));
                }
                if side.finished {
                    return Ok(None);
                }
                side.waiting_read = true;
                self.link.ready[index].notified()
            };
            ready.await;
        }
    }

    fn finish(&self) -> Result<()> {
        let mut state = self.link.state.lock().unwrap();
        if let Some(error) = &state.error {
            return Err(error.clone());
        }
        state.sides[self.side].finished = true;
        drop(state);
        self.link.ready[self.side].notify_waiters();
        self.link.space[self.side].notify_waiters();
        self.link.wake_writer();
        Ok(())
    }

    fn cancel(&self) {
        self.link.abort(runtime("stream cancelled"));
    }
}
