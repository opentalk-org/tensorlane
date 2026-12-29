//! Calls of user code for one stage, with their retries.
use std::time::{Duration, Instant};

use tl_core::{Error, Result, invalid};
use tl_exec::{Action, Attempts, CheckedOutput, InputEvent, Invocation, Output, Task, WorkerCall};
use tl_graph::{ComputeShape, OpKind, OpNode};
use tl_types::{ValueMode, WorkUnit};

use crate::OpProcess;
use crate::metrics::MetricCollector;
use crate::process::{self, Failure, Projected, Replay, Session, UnitEvidence, is_out_of_memory};
use crate::runs::Stop;

pub(super) enum Runner<'a> {
    Local(&'a dyn OpProcess),
    Process(Box<Session<'a>>),
}

pub(super) struct Caller<'a> {
    pub task: Task<'a>,
    pub unit: &'a WorkUnit,
    pub runner: Runner<'a>,
    /// Absent outside of a run.
    pub stop: Option<Stop>,
    pub metrics: Option<MetricCollector>,
    /// Limit of one attempt, if the operation has none.
    pub timeout: Option<Duration>,
    /// Compute time of the last call.
    pub sample: Option<u64>,
    /// For a unit with one call that a retry of the run has to repeat.
    pub evidence: Option<UnitEvidence>,
}

/// Rows of the call to run, counted from its start.
struct Slice {
    start: usize,
    rows: usize,
}

impl Caller<'_> {
    async fn attempt(
        &mut self,
        (input, replay): (&mut Projected, &mut Replay),
        width: Option<u32>,
        timeout: Option<Duration>,
        sink: &mut CheckedOutput<'_, impl Output>,
    ) -> std::result::Result<Option<u64>, Failure> {
        match &mut self.runner {
            Runner::Process(session) => {
                let policy = self.task.stage.value_policy;
                let auto = |mode| mode == ValueMode::Auto;
                let measured = policy.is_some_and(|policy| auto(policy.probe) || auto(policy.fill));
                session.attempt(process::Call { input, replay, width, timeout, measured }, sink).await
            }
            Runner::Local(operator) => {
                let started = Instant::now();
                let op = self.task.operation;
                let mut begun = false;
                let run = local(*operator, op, self.unit, input, width, sink, &mut begun);
                let result = match timeout {
                    None => run.await,
                    Some(limit) => tokio::time::timeout(limit, run)
                        .await
                        .unwrap_or_else(|_| Err(Error::Call("the operator timed out".into()))),
                };
                let nanos = started.elapsed().as_nanos() as u64;
                result.map(|()| Some(nanos)).map_err(|error| Failure {
                    out_of_memory: matches!(&error, Error::Call(m) | Error::Runtime(m) if is_out_of_memory(m)),
                    // Anything else than a call or runtime error would only repeat.
                    repeatable: !begun && matches!(error, Error::Call(_) | Error::Runtime(_)),
                    ambiguous: false,
                    gaps: Vec::new(),
                    error,
                })
            }
        }
    }
}

/// Run an in-process operator, one vector after the other, so that a failure belongs to the first vector
/// without output.
async fn local(
    operator: &dyn OpProcess,
    op: &OpNode,
    unit: &WorkUnit,
    input: &mut Projected,
    width: Option<u32>,
    sink: &mut CheckedOutput<'_, impl Output>,
    begun: &mut bool,
) -> Result<()> {
    let OpKind::Compute { call, shape, .. } = &op.kind else { return Err(Error::PlanStale) };
    if input.cursors.slots().len() > 0 {
        *begun = true;
        input.collect(call).await?;
    }
    let scopes = usize::try_from(sink.scopes()).map_err(|_| invalid("too many rows for one call"))?;
    let by_row = matches!(shape, ComputeShape::Map1To1 | ComputeShape::Expand1ToN);
    let step = width.filter(|_| by_row).map_or(scopes, |width| width as usize).max(1);
    let routing = match (input.is_scoped(), sink.completion_order()) {
        (true, _) => Routing::Scoped,
        (false, true) => Routing::Tagged,
        (false, false) => Routing::Ordered,
    };
    let mut start = 0;
    while start < scopes {
        let slice = Slice { start, rows: step.min(scopes - start) };
        start += slice.rows;
        let batch =
            if by_row { input.slice(op, slice.start, slice.rows).batch(&[])? } else { input.batch(&[])? };
        let result = operator.invoke(unit, batch).await?;
        *begun = true;
        process::deliver(route(op, *shape, routing, &slice, result)?, sink).await?;
    }
    Ok(())
}

/// How frames say to which rows of the call they belong.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Routing {
    /// Only by their order.
    Ordered,
    /// One row for each parent, by its number.
    Tagged,
    /// Any number of rows for each parent, as the operator says.
    Scoped,
}

/// Give the result of an in-process operator the same routing as a frame of a worker process.
fn route(
    op: &OpNode,
    shape: ComputeShape,
    routing: Routing,
    slice: &Slice,
    mut result: arrow_array::RecordBatch,
) -> Result<arrow_array::RecordBatch> {
    let rows = result.num_rows();
    if shape == ComputeShape::Map1To1 && rows != slice.rows {
        return Err(invalid(format!("the operator returned {rows} rows for {}", slice.rows)));
    }
    let (Some(port), 1) = (op.outputs.keys().next(), op.outputs.len()) else {
        return Err(invalid("an in-process operator returns one table, and this operation has several"));
    };
    let metadata = result.schema_metadata_mut();
    metadata.insert("tl.port".into(), port.clone());
    let runs = metadata.remove("tl.parents");
    if routing == Routing::Ordered {
        return Ok(result);
    }
    let runs = match runs {
        _ if routing == Routing::Tagged => {
            (0..rows).map(|row| format!("{row}:1")).collect::<Vec<_>>().join(";")
        }
        Some(runs) => runs,
        None if slice.rows == 1 => format!("0:{rows}"),
        None => return Err(invalid("the operator did not say in `tl.parents` whose rows it returned")),
    };
    let shifted = runs.split(';').map(|run| {
        let (parent, rows) = run.split_once(':')?;
        Some(format!("{}:{rows}", parent.parse::<usize>().ok()?.checked_add(slice.start)?))
    });
    let shifted: Option<Vec<_>> = shifted.collect();
    let shifted = shifted.ok_or_else(|| invalid("malformed `tl.parents`"))?;
    result.schema_metadata_mut().insert("tl.parents".into(), shifted.join(";"));
    Ok(result)
}

impl Caller<'_> {
    /// End the worker process, if there is one, and keep nothing of it.
    pub async fn discard(&mut self) {
        if let Runner::Process(session) = &mut self.runner {
            session.discard().await;
        }
    }

    /// Call until it succeeds, or until there is no other attempt.
    async fn repeat(
        &mut self,
        (mut attempts, timeout): (Attempts, Option<Duration>),
        (input, replay): (&mut Projected, &mut Replay),
        width: Option<u32>,
        output: &mut CheckedOutput<'_, impl Output>,
    ) -> Result<()> {
        let mut event = InputEvent::Ready { rows: output.scopes() };
        let mut gaps = Vec::new();
        loop {
            event = match attempts.step(event)? {
                Action::Invoke { .. } => {
                    let mut result = self.attempt((&mut *input, &mut *replay), width, timeout, output).await;
                    if result.as_ref().is_err_and(|failure| failure.ambiguous) {
                        result = self.attempt((&mut *input, &mut *replay), width, timeout, output).await;
                    }
                    self.metrics.iter().for_each(|metrics| metrics.record_call(result.is_err()));
                    match result {
                        Ok(nanos) => {
                            self.sample = nanos;
                            InputEvent::End
                        }
                        Err(failure) if failure.out_of_memory && output.divide(attempts.spent()) => {
                            InputEvent::OutOfMemory { divided: true }
                        }
                        Err(failure) if failure.repeatable => {
                            gaps = failure.gaps;
                            InputEvent::Failed(failure.error)
                        }
                        Err(failure) if failure.gaps.is_empty() => return Err(failure.error),
                        Err(failure) => return Err(process::record_gaps(failure.gaps, output)),
                    }
                }
                Action::Divide => return Err(Error::Call("the worker ran out of memory".into())),
                Action::RetryAfterMs(delay) => {
                    tokio::time::sleep(Duration::from_millis(delay)).await;
                    InputEvent::RetryDue
                }
                Action::Finish => return Ok(()),
                Action::Fail(error) if gaps.is_empty() => return Err(error),
                Action::Fail(_) => return Err(process::record_gaps(gaps, output)),
            };
        }
    }
}

impl WorkerCall for Caller<'_> {
    fn compute_sample(&mut self) -> Option<(u64, bool)> {
        self.sample.take().map(|nanos| (nanos, false))
    }

    async fn call(
        &mut self,
        input: Invocation<'_>,
        output: &mut CheckedOutput<'_, impl Output>,
    ) -> Result<()> {
        if !input.bound_to(self.task.operation, output) {
            return Err(invalid("a call of another operation"));
        }
        let (width, spent) = (input.width(), input.spent());
        let mut input = Projected::new(input, output.scopes())?;
        let attempts = Attempts::start(self.task)?.spend(spent)?;
        let timeout = attempts.timeout.or(self.timeout);
        // A vector that failed beside others is looked for in another attempt.
        let repeats = attempts.repeats() || width.is_some();
        let replay = Replay::new(self.task.operation, input.cursors.slots(), repeats);
        let mut replay = replay.follow(self.evidence.clone());
        self.sample = None;
        let done = self.repeat((attempts, timeout), (&mut input, &mut replay), width, output).await;
        if done.is_err() {
            replay.save()?;
        }
        done
    }

    fn cancelled(&self) -> bool {
        self.stop.as_ref().is_some_and(Stop::is_set)
    }

    async fn close(&mut self) -> Result<Option<Vec<u8>>> {
        match &mut self.runner {
            Runner::Local(_) => Ok(None),
            Runner::Process(session) => session.close().await,
        }
    }
}
