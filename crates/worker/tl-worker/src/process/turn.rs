//! One call over its own socket: the input, then output frames and requests, then one terminal record.
use std::os::unix::net::UnixStream as StdStream;
use std::sync::Arc;

use tl_core::{Error, Map, Result, runtime};
use tl_exec::{CheckedOutput, Cursors, Output};
use tl_graph::OpNode;
use tokio::io::{AsyncWriteExt, Interest};
use tokio::net::UnixStream;

use super::blob::{self, Reach};
use super::child::Child;
use super::clock::{Broken, Clock};
use super::frame::{
    CONTROL, Frame, FrameMode, Received, TEXT, expect_end, receive, receive_record, send_record,
};
use super::journal::Journal;
use super::output;
use super::replay::Replay;

/// How a call ended that kept to the protocol.
pub(super) enum End {
    Done {
        compute_ns: Option<u64>,
    },
    /// These rows failed. All others were delivered.
    Gaps(Vec<(u32, String)>),
    /// The call raised an error, and the worker goes on only if `warm`.
    Raised {
        message: String,
        warm: bool,
    },
    /// An actor failed before it changed. A new process can start from `state`.
    Aborted {
        state: Vec<u8>,
        message: String,
    },
}

/// A call that gave no complete result.
pub(crate) struct Failure {
    pub error: Error,
    /// Rows that the worker named as failed. All others were delivered.
    pub gaps: Vec<(u32, String)>,
    /// The call can start over: it took and delivered nothing, or its replay repeats what it did.
    pub repeatable: bool,
    pub out_of_memory: bool,
    /// Vectors ran side by side, so nobody knows which one failed. From now on they run one by one.
    pub ambiguous: bool,
}

impl Failure {
    /// An error of the host or of the protocol, which a retry would only repeat.
    pub fn fatal(error: Error) -> Self {
        Self { error, gaps: Vec::new(), repeatable: false, out_of_memory: false, ambiguous: false }
    }
}

/// How a new process starts its session.
pub(super) struct Start {
    pub control: Vec<u8>,
    /// State to resume an actor from, which may be empty.
    pub state: Option<Vec<u8>>,
}

/// Open a session if there is none yet, and send the input of one call.
pub(super) async fn begin(
    child: &mut Child,
    start: Option<Start>,
    input: &Frame,
    clock: &Clock,
) -> std::result::Result<(UnixStream, StdStream), Broken> {
    let Child { socket: control, outgrown, .. } = child;
    let send = async {
        if let Some(start) = &start {
            open(control, &start.control, start.state.as_deref()).await?;
        }
        let (mut socket, held) = Child::turn(control).await?;
        input.send(&mut socket).await?;
        Ok((socket, held))
    };
    tokio::select! {
        biased;
        sent = clock.worker(send) => sent,
        error = outgrown => Err(Broken::Worker(error)),
    }
}

pub(super) struct Turn<'a> {
    pub op: &'a OpNode,
    pub mode: FrameMode,
    pub cursors: &'a mut Cursors,
    /// What earlier attempts of the call took and delivered.
    pub replay: &'a mut Replay,
    /// Counts since before the worker started.
    pub clock: &'a mut Clock,
    /// Present if the input or output can hold blobs. The worker then asks for them and sends new ones.
    pub reach: Option<Reach<'a>>,
    pub journal: Option<&'a mut Journal>,
    /// The worker answers a failed actor call with the state before it.
    pub aborts: bool,
    /// Set once the call took input from a cursor or delivered output: then only a replay repeats it.
    pub begun: &'a mut bool,
}

impl Turn<'_> {
    /// The input has been sent. Every wait for the worker ends at the deadline.
    pub async fn run(
        mut self,
        socket: &mut UnixStream,
        control: &UnixStream,
        held: StdStream,
        sink: &mut CheckedOutput<'_, impl Output>,
    ) -> std::result::Result<End, Broken> {
        let pulls = self.replay.has_cursors();
        // The worker reads on while it can ask for more.
        let open = pulls || self.reach.is_some();
        if !open {
            close(self.clock, socket).await?;
        }
        // Keep the passed worker endpoint open until the worker writes its first byte or closes `control`:
        // macOS XNU's `unp_gc` can shut down an in-flight socketpair fd if no process still holds it.
        self.clock.worker(wait_adopted(socket, control)).await?;
        drop(held);
        let (mut turns, mut consumed) = (None, false);
        loop {
            let end = match self.clock.worker(receive(socket)).await? {
                Received::Batch(_) if turns.is_some() || consumed => {
                    return Err(broken("the worker sent output after its state"));
                }
                Received::Batch(frame) => {
                    let batch = frame.decode().map_err(Broken::Worker)?;
                    if let Some(reach) = &self.reach {
                        reach.blobs.check(&batch).await.map_err(Broken::Worker)?;
                    }
                    *self.begun = true;
                    let frames = output::split(batch).map_err(Broken::Worker)?;
                    let frames = self.replay.fresh(frames, frame.len()).map_err(Broken::Worker)?;
                    self.clock.host(output::deliver_all(frames, sink)).await?;
                    continue;
                }
                Received::Tag(b'I') if pulls => {
                    *self.begun = true;
                    self.page(socket).await?;
                    continue;
                }
                Received::Tag(b'J') if self.journal.is_some() && turns.is_none() => {
                    turns = Some(self.clock.worker(receive_record(socket, CONTROL)).await?);
                    continue;
                }
                Received::Tag(b'K') if self.replay.expects_positions() => {
                    let record = self.clock.worker(receive_record(socket, CONTROL)).await?;
                    let positions = output::positions(&record, &self.replay.given());
                    self.replay.report(positions.map_err(Broken::Worker)?);
                    consumed = true;
                    continue;
                }
                Received::Tag(tag) if blob::is_request(tag) => {
                    let Some(reach) = &mut self.reach else {
                        return Err(broken("the worker asked for blobs in a call without any"));
                    };
                    blob::serve(tag, socket, reach, self.clock).await?;
                    continue;
                }
                Received::Tag(tag) => self.terminal(tag, turns, socket, sink).await?,
                Received::End => return Err(broken("the worker ended without a result")),
            };
            if matches!(end, End::Done { .. } | End::Gaps(_)) {
                if open {
                    close(self.clock, socket).await?;
                }
                self.clock.worker(expect_end(socket)).await?;
            }
            return Ok(end);
        }
    }

    async fn terminal(
        &mut self,
        tag: u8,
        turns: Option<Vec<u8>>,
        socket: &mut UnixStream,
        sink: &mut CheckedOutput<'_, impl Output>,
    ) -> std::result::Result<End, Broken> {
        let clock = &*self.clock;
        Ok(match tag {
            b'D' => {
                let record = clock.worker(receive_record(socket, CONTROL)).await?;
                self.replay.check().map_err(Broken::Worker)?;
                let compute_ns = output::finish(&record, sink).map_err(Broken::Worker)?;
                if let Some(journal) = &mut self.journal {
                    let turns = turns.ok_or_else(|| broken("the worker sent no actor state"))?;
                    journal.append(&turns, sink.scopes()).map_err(Broken::Worker)?;
                }
                End::Done { compute_ns }
            }
            b'H' if self.journal.is_none() => {
                let record = clock.worker(receive_record(socket, 2 * TEXT)).await?;
                End::Gaps(output::gaps(&record, self.op, sink).map_err(Broken::Worker)?)
            }
            b'E' | b'U' => End::Raised { message: raised(clock, socket).await?, warm: tag == b'U' },
            b'A' if self.aborts => {
                let state = clock.worker(receive_record(socket, CONTROL)).await?;
                End::Aborted { state, message: raised(clock, socket).await? }
            }
            _ => return Err(broken(&format!("unexpected worker record {:?}", char::from(tag)))),
        })
    }

    /// Answer a request for more rows of one argument.
    async fn page(&mut self, socket: &mut UnixStream) -> std::result::Result<(), Broken> {
        let slot = self.clock.worker(receive_record(socket, CONTROL)).await?;
        let slot = text(slot).map_err(Broken::Worker)?;
        if self.clock.worker(self.replay.resend(&slot, socket)).await? {
            return Ok(());
        }
        let (cursors, reach, mode) = (&mut *self.cursors, &self.reach, self.mode);
        let page = async {
            let (mut batch, more) = cursors.pull(&slot).await?;
            if let Some(reach) = reach {
                reach.blobs.grant(&batch).await?;
            }
            // Metadata of a stored page means nothing to the worker.
            let metadata = batch.schema_metadata_mut();
            metadata.clear();
            if more {
                metadata.insert("tl.more".into(), serde_json::to_string(&[&slot]).map_err(runtime)?);
            }
            Ok((Frame::encode(&batch, mode)?, batch.num_rows() as u64, more))
        };
        let (frame, rows, more) = self.clock.host(page).await?;
        // The input gives each page once, so it is kept before anything can go wrong with the worker.
        let frame = Arc::new(frame);
        self.replay.store(&slot, &frame, mode, (rows, more)).map_err(Broken::Host)?;
        self.clock.worker(frame.send(socket)).await?;
        self.replay.sent(&slot, (rows, more));
        Ok(())
    }
}

/// Wait until the worker writes its first byte on `socket` (without consuming it) or closes `control`.
async fn wait_adopted(socket: &UnixStream, control: &UnixStream) -> Result<()> {
    let worker_spoke = socket.async_io(Interest::READABLE, || {
        let mut buf = [0_u8; 1];
        rustix::net::recv(socket, &mut buf, rustix::net::RecvFlags::PEEK)
            .map(|_| ())
            .map_err(std::io::Error::from)
    });
    let control_closed = async {
        loop {
            control.readable().await?;
            match control.try_read(&mut [0]) {
                Ok(_) => return Ok::<(), std::io::Error>(()),
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => continue,
                Err(_) => return Ok(()),
            }
        }
    };
    tokio::select! {
        spoke = worker_spoke => spoke.map_err(runtime),
        closed = control_closed => closed.map_err(runtime),
    }
}

/// Tell the worker that it gets nothing more.
async fn close(clock: &Clock, socket: &mut UnixStream) -> std::result::Result<(), Broken> {
    clock.worker(async { socket.shutdown().await.map_err(runtime) }).await
}

async fn raised(clock: &Clock, socket: &mut UnixStream) -> std::result::Result<String, Broken> {
    text(clock.worker(receive_record(socket, TEXT)).await?).map_err(Broken::Worker)
}

fn broken(text: &str) -> Broken {
    Broken::Worker(runtime(text))
}

fn text(data: Vec<u8>) -> Result<String> {
    String::from_utf8(data).map_err(runtime)
}

/// Start a session: the operation, then the state to resume an actor from, which may be empty.
pub(super) async fn open(socket: &mut UnixStream, control: &[u8], state: Option<&[u8]>) -> Result<()> {
    send_record(socket, control).await?;
    if let Some(state) = state {
        if state.len() > CONTROL {
            return Err(runtime("the state of an actor exceeds 16 MiB"));
        }
        send_record(socket, state).await?;
    }
    Ok(())
}

/// Whether an error text of a worker reports that memory ran out.
pub(crate) fn is_out_of_memory(message: &str) -> bool {
    message.contains("MemoryError") || message.to_ascii_lowercase().contains("out of memory")
}

/// Whether every failed row reports that memory ran out: no result is missing for another reason.
pub(super) fn all_out_of_memory(gaps: &[(u32, String)]) -> bool {
    gaps.iter().all(|(_, detail)| is_out_of_memory(detail))
}

/// Request of a session, as both worker runtimes parse it.
#[derive(serde::Serialize)]
pub(super) struct Control<'a> {
    pub id: &'a tl_graph::NodeId,
    pub kind: &'a tl_graph::OpKind,
    pub outputs: &'a Map<tl_graph::PortId, tl_graph::Schema>,
    pub hints: &'a tl_graph::TuneHints,
    #[serde(skip_serializing_if = "<[_]>::is_empty")]
    pub actors: &'a [tl_graph::ActorId],
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub resume: bool,
}
