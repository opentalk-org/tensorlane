//! One call over its own socket: the input, then output frames and requests, then one terminal record.
use tl_core::{Map, Result, runtime};
use tl_exec::{CheckedOutput, Cursors, IteratorPositions, Output};
use tl_graph::OpNode;
use tokio::io::AsyncWriteExt;
use tokio::net::UnixStream;

use super::blob::{self, Reach};
use super::clock::{Broken, Clock};
use super::frame::{
    CONTROL, Frame, FrameMode, Received, TEXT, expect_end, receive, receive_record, send_record,
};
use super::journal::Journal;
use super::output;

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

pub(super) struct Turn<'a> {
    pub op: &'a OpNode,
    pub mode: FrameMode,
    pub cursors: &'a mut Cursors,
    /// Counts since before the worker started.
    pub clock: &'a mut Clock,
    /// Present if the input or output can hold blobs. The worker then asks for them and sends new ones.
    pub reach: Option<Reach<'a>>,
    pub journal: Option<&'a mut Journal>,
    /// The worker answers a failed actor call with the state before it.
    pub aborts: bool,
    /// Set once the call took input from a cursor or delivered output: it cannot start over then.
    pub begun: &'a mut bool,
}

impl Turn<'_> {
    /// The input has been sent. Every wait for the worker ends at the deadline.
    pub async fn run(
        mut self,
        socket: &mut UnixStream,
        sink: &mut CheckedOutput<'_, impl Output>,
    ) -> std::result::Result<End, Broken> {
        let pulls = self.cursors.slots().len() > 0;
        // The worker reads on while it can ask for more.
        let open = pulls || self.reach.is_some();
        if !open {
            close(self.clock, socket).await?;
        }
        let (mut turns, mut consumed) = (None, false);
        let mut pulled: IteratorPositions =
            self.cursors.slots().map(|slot| (slot.clone(), (0, false))).collect();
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
                    self.clock.host(output::deliver(batch, sink)).await?;
                    continue;
                }
                Received::Tag(b'I') if pulls => {
                    *self.begun = true;
                    self.page(socket, &mut pulled).await?;
                    continue;
                }
                Received::Tag(b'J') if self.journal.is_some() && turns.is_none() => {
                    turns = Some(self.clock.worker(receive_record(socket, CONTROL)).await?);
                    continue;
                }
                Received::Tag(b'K') if !consumed && sink.consumed().is_some() => {
                    let record = self.clock.worker(receive_record(socket, CONTROL)).await?;
                    let positions = output::positions(&record, &pulled).map_err(Broken::Worker)?;
                    if let Some(consumed) = sink.consumed() {
                        *consumed = Some(positions);
                    }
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
    async fn page(
        &mut self,
        socket: &mut UnixStream,
        pulled: &mut IteratorPositions,
    ) -> std::result::Result<(), Broken> {
        let slot = self.clock.worker(receive_record(socket, CONTROL)).await?;
        let slot = text(slot).map_err(Broken::Worker)?;
        let (cursors, reach, mode) = (&mut *self.cursors, &self.reach, self.mode);
        let page = async {
            let (mut batch, more) = cursors.pull(&slot).await?;
            if let Some(reach) = reach {
                reach.blobs.grant(&batch).await?;
            }
            if let Some((rows, ended)) = pulled.get_mut(&slot) {
                (*rows, *ended) = (*rows + batch.num_rows() as u64, !more);
            }
            // Metadata of a stored page means nothing to the worker.
            let metadata = batch.schema_metadata_mut();
            metadata.clear();
            if more {
                metadata.insert("tl.more".into(), serde_json::to_string(&[&slot]).map_err(runtime)?);
            }
            Frame::encode(&batch, mode)
        };
        let frame = self.clock.host(page).await?;
        self.clock.worker(frame.send(socket)).await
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
