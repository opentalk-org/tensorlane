//! Python and Rust operators in processes of their own. The host talks to them over private Unix sockets and
//! sealed shared memory, exactly as `rs-worker` and the Python SDK expect.
mod archive;
mod blob;
mod child;
mod clock;
mod evidence;
mod frame;
mod journal;
mod output;
mod pool;
mod printer;
mod project;
mod replay;
mod seal;
mod secret;
mod service;
mod session;
mod turn;
mod vram;

use std::sync::Arc;
use std::time::Duration;

use arrow_array::RecordBatch;
use async_trait::async_trait;
use tl_columns::has_blob_descriptors;
use tl_core::{Error, Map, Result, invalid, runtime};
use tl_exec::Feed;
use tl_graph::{CallSpec, OpKind, OpNode, Runtime};
use tl_types::WorkUnit;

use self::child::{Child, Room};
use self::pool::{Mode, Pool};
use self::printer::explained;
use self::seal::Cipher;
use self::secret::Redactor;
use crate::OpProcess;
use crate::admission::{AdmissionController, AdmissionGuard};
use crate::lease::Lease;

pub use self::child::Launch;
pub use self::evidence::UnitEvidence;
pub use self::frame::FrameMode;
pub use self::printer::UnitLogs;
pub use self::secret::Secret;

pub(crate) use self::output::{deliver, record_gaps};
pub(crate) use self::pool::Warm;
pub(crate) use self::project::Projected;
pub(crate) use self::replay::{RETAINED, Replay};
pub(crate) use self::session::{Call, Session, Supplies};
pub(crate) use self::turn::{Failure, is_out_of_memory};
pub(crate) use self::vram::Sampler;

/// One operator and how to run it.
#[derive(Clone, Debug)]
pub struct ProcessConfig {
    pub launch: Launch,
    pub operation: Arc<OpNode>,
    /// Values for the secrets that the operation names. They only go over the private socket.
    pub secrets: Map<String, Secret>,
    /// Memory of the process and its descendants, which every unit reserves. More counts as out of memory.
    pub memory_bytes: u64,
    /// Limit of a call from outside a unit. Units take theirs from the operation.
    pub timeout: Option<Duration>,
    /// Length of the files that one process may have in its scratch space.
    pub scratch_bytes: u64,
    pub frames: FrameMode,
    /// Whether units keep what the process writes to stdout and stderr. Secret values are left out.
    pub logs: bool,
}

/// An operator that runs in worker processes. Concurrent units get one each, and an idle one stays warm.
pub struct SubprocessOp {
    config: ProcessConfig,
    /// The call with its secrets filled in.
    kind: OpKind,
    confidential: bool,
    /// Present if units keep what the process writes.
    redactor: Option<Arc<Redactor>>,
    idle: Arc<Pool>,
}

impl SubprocessOp {
    pub fn new(config: ProcessConfig) -> Result<Self> {
        if config.memory_bytes == 0 {
            return Err(invalid("a worker process needs memory"));
        }
        let mut kind = config.operation.kind.clone();
        let OpKind::Compute { call, .. } = &mut kind else {
            return Err(invalid("only a compute operation runs in a process"));
        };
        let call: &mut CallSpec = call;
        let args = call.args.values_mut().chain(call.constructor.values_mut());
        let confidential = secret::inject(args, &config.secrets)?;
        let redactor = config.logs.then(|| Arc::new(Redactor::new(config.secrets.values())));
        Ok(Self { config, kind, confidential, redactor, idle: Arc::default() })
    }

    pub fn operation(&self) -> &OpNode {
        &self.config.operation
    }

    fn call(&self) -> Result<&CallSpec> {
        match &self.kind {
            OpKind::Compute { call, .. } => Ok(call),
            _ => Err(Error::PlanStale),
        }
    }

    /// Whether a session starts with a state, or can return to one after a failure.
    fn resumes(&self, state: Option<&[u8]>) -> bool {
        let op = self.operation();
        state.is_some() || !op.actors.is_empty() && op.hints.contains_key("retries")
    }

    /// An error of a call with secrets could quote them.
    fn conceal(&self, error: Error, text: &str) -> Error {
        match error {
            error if !self.confidential => error,
            Error::Call(_) => Error::Call(text.into()),
            _ => runtime(text),
        }
    }

    /// Memory that a process may grow to.
    pub(crate) fn memory_bytes(&self) -> u64 {
        self.config.memory_bytes
    }

    /// The key for the states of `actor`, if this operation reads secrets.
    fn cipher(&self, actor: &str) -> Result<Option<Cipher>> {
        Cipher::new(actor, &self.operation().secret_names(), &self.config.secrets)
    }

    /// Start a process. Everything after this waits for it, and counts against the time of a call.
    fn start(&self, mode: Mode, lease: Option<Lease>, mounts: bool) -> Result<Warm> {
        let ProcessConfig { memory_bytes, scratch_bytes, .. } = self.config;
        let room = Room { memory_bytes, scratch_bytes, lease, mounts, logs: self.redactor.clone() };
        Ok(Warm { mode, child: Child::start(&self.config.launch, "--session", room)? })
    }

    /// The first record of a session.
    fn control(&self, mode: Mode, resume: bool) -> Result<Vec<u8>> {
        let op = self.operation();
        let mut hints = op.hints.clone();
        if let (Some(width), Some(hint)) = (mode.width, hints.get_mut("batch")) {
            *hint = width.to_string();
        }
        if mode.serial {
            hints.remove("concurrency");
        }
        let (id, kind, outputs, actors) = (&op.id, &self.kind, &op.outputs, &op.actors);
        serde_json::to_vec(&turn::Control { id, kind, outputs, hints: &hints, actors, resume })
            .map_err(runtime)
    }

    /// Take the idle process, together with the memory that it holds on this node.
    pub(crate) fn claim(&self, admission: &AdmissionController) -> Option<(Warm, AdmissionGuard)> {
        self.idle.claim(admission)
    }

    /// Give back an idle process that was claimed in vain.
    pub(crate) fn unclaim(&self, warm: Warm, guard: AdmissionGuard) {
        self.idle.put(warm, guard);
    }

    /// Keep the process of a unit that is done, with a reservation of its own for the `bytes` that it has.
    fn keep(&self, mut warm: Warm, bytes: u64) {
        // Otherwise dropping it kills and reaps it.
        if let Some(guard) = warm.retire(bytes) {
            guard.controller().watch(&self.idle);
            self.idle.put(warm, guard);
        }
    }
}

impl SubprocessOp {
    /// Call a method in a process of its own. Without a reply the caller keeps the state that it has.
    async fn call_actor(
        &self,
        (actor, state): (&str, Option<&[u8]>),
        (method, payload): (&str, &[u8]),
        feed: Option<Feed>,
    ) -> Result<(Vec<u8>, Vec<u8>)> {
        if self.runtime() != Runtime::Python {
            return Err(invalid("only Python has actors"));
        }
        let cipher = self.cipher(actor)?;
        let state = state.map(|state| seal::open(cipher.as_ref(), actor, state)).transpose()?;
        let CallSpec { file, symbol, constructor, .. } = self.call()?.clone();
        let call = CallSpec { file, symbol, constructor, ..CallSpec::default() };
        let ProcessConfig { memory_bytes, scratch_bytes, .. } = self.config;
        let room =
            Room { memory_bytes, scratch_bytes, lease: None, mounts: false, logs: self.redactor.clone() };
        let mut child = Child::start(&self.config.launch, "--service", room)?;
        let request = service::Request { call: &call, state: state.as_deref(), method, payload, feed };
        let Child { socket, outgrown, .. } = &mut child;
        let result = tokio::select! {
            biased;
            result = service::invoke(socket, request, self.config.timeout) => result,
            error = outgrown => Err(service::Failure::Actor(error)),
        };
        let printer = child.printer.clone();
        child.stop().await;
        let response = result.map_err(|failure| {
            let error = match failure {
                // It says nothing about the actor or its secrets.
                service::Failure::Caller(error) => return error,
                service::Failure::Actor(error) => error,
            };
            let written = printer.map(|printer| printer.finish(&UnitLogs::default())).unwrap_or_default();
            self.conceal(explained(error, &written), "actor call with secret failed")
        })?;
        let state = match &cipher {
            None => response.state,
            Some(cipher) => {
                let mut sealed = Vec::with_capacity(response.state.len() + 64);
                cipher.seal(actor, &response.state, &mut sealed)?;
                sealed
            }
        };
        Ok((state, response.reply))
    }
}

#[async_trait]
impl OpProcess for SubprocessOp {
    fn runtime(&self) -> Runtime {
        match &self.kind {
            OpKind::Compute { runtime, .. } => *runtime,
            _ => Runtime::Python,
        }
    }

    /// Run one call outside of a unit. `input` has a column for each value slot. The rows of all parents
    /// come back in one batch, and several parents are told apart by `tl.parents`. No unit accounts for the
    /// process, so it does not stay, and nobody stores blobs for it.
    async fn invoke(&self, _unit: &WorkUnit, input: RecordBatch) -> Result<RecordBatch> {
        let blobs = self.operation().outputs.values().flatten().any(|field| field.ty.contains_blob());
        let given = |field: &Arc<arrow_schema::Field>| has_blob_descriptors(field.data_type());
        if blobs || input.schema_ref().fields().iter().any(given) {
            return Err(invalid("a call outside of a unit has no store for blobs"));
        }
        let slots = project::slots(self.operation(), self.call()?, &input)?;
        crate::exec::invoke_once(self, slots, self.config.timeout).await
    }

    /// `payload` is JSON `[args, kwargs]`, and `state` is what the call before this one returned. Returns the next state and the JSON result, which is an array of
    /// the yielded values for a generator. The caller must store the state before it gives out the result.
    /// The state of an actor that reads secrets is encrypted, and only a grant of the same secrets opens it.
    async fn invoke_actor(
        &self,
        actor: &str,
        state: Option<&[u8]>,
        method: &str,
        payload: &[u8],
    ) -> Result<(Vec<u8>, Vec<u8>)> {
        self.call_actor((actor, state), (method, payload), None).await
    }

    async fn feed_actor(
        &self,
        actor: &str,
        state: Option<&[u8]>,
        method: &str,
        payload: &[u8],
        feed: Feed,
    ) -> Result<(Vec<u8>, Vec<u8>)> {
        self.call_actor((actor, state), (method, payload), Some(feed)).await
    }
}
