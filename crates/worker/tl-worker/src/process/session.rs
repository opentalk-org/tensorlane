//! The worker process of one unit. It serves call after call, and a failed one replaces it.
use std::sync::Arc;
use std::time::Duration;

use tl_core::{Error, Result, runtime};
use tl_exec::{CheckedOutput, Output};
use tokio::net::UnixStream;

use super::SubprocessOp;
use super::blob::Reach;
use super::child::Child;
use super::clock::{Broken, Clock};
use super::frame::Frame;
use super::journal::Journal;
use super::pool::{Mode, Warm};
use super::project::Projected;
use super::seal::{self, Cipher};
use super::turn::{self, End, Turn, all_out_of_memory, is_out_of_memory};
use crate::exec::Blobs;
use crate::lease::{Lease, Reserved};

/// A call that gave no complete result.
pub(crate) struct Failure {
    pub error: Error,
    /// Rows that the worker named as failed. All others were delivered.
    pub gaps: Vec<(u32, String)>,
    /// The call took and delivered nothing, so it can start over.
    pub fresh: bool,
    pub out_of_memory: bool,
}

impl Failure {
    /// An error of the host or of the protocol, which a retry would only repeat.
    pub fn fatal(error: Error) -> Self {
        Self { error, gaps: Vec::new(), fresh: false, out_of_memory: false }
    }
}

/// What a unit gives its session.
#[derive(Default)]
pub(crate) struct Supplies {
    /// State of the actor before the unit, as it was stored.
    pub state: Option<Vec<u8>>,
    /// An idle process that the unit took over.
    pub warm: Option<Warm>,
    /// Held by every process. A session without one keeps no idle process.
    pub lease: Option<Arc<Reserved>>,
    /// Present if the operation reads or writes blobs.
    pub blobs: Option<Arc<Blobs>>,
}

pub(crate) struct Session<'a> {
    op: &'a SubprocessOp,
    warm: Option<Warm>,
    lease: Option<Arc<Reserved>>,
    blobs: Option<Arc<Blobs>>,
    journal: Option<Journal>,
    /// Encrypts the states of an actor that reads secrets.
    cipher: Option<Cipher>,
    supplied: Option<Vec<u8>>,
    /// State that a new process has to start from.
    state: Option<Vec<u8>>,
}

pub(crate) struct Call<'a> {
    pub input: &'a mut Projected,
    /// Rows of one vector, which shrinks after memory ran out.
    pub width: Option<u32>,
    pub timeout: Option<Duration>,
    /// Ask for the time that the call computed.
    pub measured: bool,
}

impl<'a> Session<'a> {
    pub fn new(op: &'a SubprocessOp, supplies: Supplies) -> Result<Self> {
        let Supplies { state: supplied, warm, lease, blobs } = supplies;
        let supplied = supplied.filter(|state| !state.is_empty());
        let actor = op.operation().actors.first();
        let cipher = actor.map(|actor| op.cipher(actor)).transpose()?.flatten();
        let state = match (actor, &supplied) {
            (Some(actor), Some(state)) => Some(seal::open(cipher.as_ref(), actor, state)?),
            _ => None,
        };
        let journal = actor.map(|_| Journal::new(state.clone()));
        Ok(Self { op, warm, lease, blobs, journal, cipher, supplied, state })
    }

    /// One attempt. A process that failed is gone when this returns, and so is its memory.
    pub async fn attempt(
        &mut self,
        call: Call<'_>,
        sink: &mut CheckedOutput<'_, impl Output>,
    ) -> std::result::Result<Option<u64>, Failure> {
        let mut begun = false;
        let result = self.exchange(call, sink, &mut begun).await;
        let failure = match result {
            Ok(End::Done { compute_ns }) => return Ok(compute_ns),
            Ok(end) => {
                let untouched = sink.rows().values().all(|rows| *rows == 0);
                self.ended(end, begun, untouched).await
            }
            Err(Broken::Host(error)) => {
                self.discard().await;
                return Err(Failure::fatal(error));
            }
            Err(Broken::Worker(error)) => self.broken(error, begun).await,
            Err(Broken::TimedOut) => {
                self.discard().await;
                let message = "the worker call timed out, and its external effects are unknown";
                Failure {
                    error: Error::Call(message.into()),
                    gaps: Vec::new(),
                    fresh: !begun && self.journal.is_none(),
                    out_of_memory: false,
                }
            }
        };
        Err(self.conceal(failure))
    }

    async fn exchange(
        &mut self,
        call: Call<'_>,
        sink: &mut CheckedOutput<'_, impl Output>,
        begun: &mut bool,
    ) -> std::result::Result<End, Broken> {
        let (retained, ready) = (sink.missing().is_some(), sink.completion_order());
        let options = [
            ("tl.sample", call.measured),
            ("tl.retain", retained),
            ("tl.ready", ready),
            ("tl.blobs", self.blobs.is_some()),
            ("tl.replay", sink.consumed().is_some() && call.input.cursors.slots().len() > 0),
        ];
        let batch = call.input.batch(&options).map_err(Broken::Host)?;
        if let Some(blobs) = &self.blobs {
            blobs.grant(&batch).await.map_err(Broken::Host)?;
        }
        let frames = self.op.config.frames;
        let encoded = tokio::task::spawn_blocking(move || Frame::encode(&batch, frames)).await;
        let input = encoded.map_err(runtime).flatten().map_err(Broken::Host)?;
        // A failed vector is found as the first one without output. Vectors that ran beside it would run
        // again, so one has to be delivered before the next one starts.
        let mode = Mode { width: call.width, serial: call.width.is_some() && retained && !ready };
        if self.warm.as_ref().is_some_and(|warm| warm.mode != mode) {
            self.discard().await;
        }

        // From here on, everything waits for the worker.
        let mut clock = Clock::start(call.timeout);
        let mut socket = None;
        if let Some(warm) = &mut self.warm {
            match begin(&mut warm.child, None, &input, &clock).await {
                Ok(open) => socket = Some(open),
                // It died since the last call, and nothing of this one has reached it.
                Err(Broken::Worker(_)) if self.journal.is_none() => self.discard().await,
                Err(broken) => return Err(broken),
            }
        }
        let aborts = self.journal.is_some() && self.op.resumes(None);
        let mut socket = match socket {
            Some(socket) => socket,
            None => {
                let state = self.state.take();
                let resume = self.op.resumes(state.as_deref());
                let control = self.op.control(mode, resume).map_err(Broken::Host)?;
                let start = Start { control, state: resume.then(|| state.unwrap_or_default()) };
                let lease = self.lease.clone().map(Lease::Unit);
                let warm = self.op.start(mode, lease, self.blobs.is_some()).map_err(Broken::Worker)?;
                let warm = self.warm.insert(warm);
                begin(&mut warm.child, Some(start), &input, &clock).await?
            }
        };
        let Some(Warm { child, .. }) = &mut self.warm else {
            return Err(Broken::Host(Error::PlanStale));
        };
        let scratch = child.scratch().map_err(Broken::Host)?.to_owned();
        let dir = self.op.config.launch.dir.clone();
        let reach = self.blobs.as_ref().zip(child.mounts.as_mut());
        let turn = Turn {
            op: self.op.operation(),
            mode: frames,
            cursors: &mut call.input.cursors,
            clock: &mut clock,
            reach: reach.map(|(blobs, mounts)| Reach { blobs, mounts, scratch, dir }),
            journal: self.journal.as_mut(),
            aborts,
            begun,
        };
        tokio::select! {
            biased;
            end = turn.run(&mut socket, sink) => end,
            error = &mut child.outgrown => Err(Broken::Worker(error)),
        }
    }

    async fn ended(&mut self, end: End, begun: bool, untouched: bool) -> Failure {
        let failed = |message: String| Failure {
            out_of_memory: is_out_of_memory(&message),
            error: Error::Call(message),
            gaps: Vec::new(),
            fresh: !begun,
        };
        match end {
            End::Gaps(gaps) => {
                let detail = gaps.first().map_or_else(String::new, |(_, detail)| detail.clone());
                Failure {
                    out_of_memory: untouched && all_out_of_memory(&gaps),
                    error: Error::Call(detail),
                    gaps,
                    fresh: !begun,
                }
            }
            End::Raised { message, warm } => {
                if !warm {
                    self.discard().await;
                }
                let failure = failed(message);
                // The actor may have changed before it failed, and nobody knows its state.
                Failure { fresh: failure.fresh && self.journal.is_none(), ..failure }
            }
            End::Aborted { state, message } => {
                self.discard().await;
                self.state = Some(state);
                failed(message)
            }
            End::Done { .. } => Failure::fatal(Error::PlanStale),
        }
    }

    /// The process died, broke the protocol or grew too large.
    async fn broken(&mut self, error: Error, begun: bool) -> Failure {
        let killed = match &self.warm {
            Some(warm) => warm.child.was_killed().await,
            None => false,
        };
        self.discard().await;
        let out_of_memory = killed || is_out_of_memory(&error.to_string());
        let error = if killed { Error::Call("out of memory: the worker was killed".into()) } else { error };
        Failure { error, gaps: Vec::new(), fresh: !begun && self.journal.is_none(), out_of_memory }
    }

    /// An error of a call with secrets could quote them.
    fn conceal(&self, mut failure: Failure) -> Failure {
        if self.op.confidential {
            let text = "a worker call with a secret failed";
            failure.error = Error::Call(text.into());
            failure.gaps.iter_mut().for_each(|(_, detail)| *detail = text.into());
        }
        failure
    }

    /// Kill the process and wait until it is gone.
    pub async fn discard(&mut self) {
        if let Some(warm) = self.warm.take() {
            warm.child.stop().await;
        }
    }

    /// The unit is complete. Keep the process for the next one, unless an actor lives in it. Returns the
    /// states of the actor.
    pub async fn close(&mut self) -> Result<Option<Vec<u8>>> {
        let Some(journal) = self.journal.take() else {
            if let Some(warm) = self.warm.take() {
                self.op.keep(warm);
            }
            return Ok(None);
        };
        self.discard().await;
        let supplied = self.supplied.take();
        if journal.last().is_none() {
            // An actor without calls stays as it was.
            return Ok(Some(supplied.unwrap_or_default()));
        }
        let journal = journal.into_bytes();
        match (&self.cipher, self.op.operation().actors.first()) {
            (Some(cipher), Some(actor)) => {
                cipher.seal_journal(actor, &journal, supplied.as_deref()).map(Some)
            }
            _ => Ok(Some(journal)),
        }
    }
}

/// How a new process starts its session.
struct Start {
    control: Vec<u8>,
    /// State to resume an actor from, which may be empty.
    state: Option<Vec<u8>>,
}

/// Open a session if there is none yet, and send the input of one call.
async fn begin(
    child: &mut Child,
    start: Option<Start>,
    input: &Frame,
    clock: &Clock,
) -> std::result::Result<UnixStream, Broken> {
    let Child { socket: control, outgrown, .. } = child;
    let send = async {
        if let Some(start) = &start {
            turn::open(control, &start.control, start.state.as_deref()).await?;
        }
        let mut socket = Child::turn(control).await?;
        input.send(&mut socket).await?;
        Ok(socket)
    };
    tokio::select! {
        biased;
        sent = clock.worker(send) => sent,
        error = outgrown => Err(Broken::Worker(error)),
    }
}
