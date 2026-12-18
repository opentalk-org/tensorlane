//! A control record and sealed input, followed by provisional output and one
//! terminal. Do not admit a trailing frame as a later invocation's result.
use super::{
    ipc, output,
    stage::{Process, Stage, pair},
};
use serde::Serialize;
use std::sync::Arc;
use tl_core::{Map, Result, runtime};
use tl_exec::{CheckedOutput, Output};
use tl_graph::{NodeId, OpKind, OpNode, PortId, Schema, TuneHints};
use tl_net::Sealed;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;
use tokio::sync::Semaphore;

pub(super) const CONTROL: usize = 16 << 20;

#[derive(Serialize)]
struct Request<'a> {
    id: &'a NodeId,
    kind: &'a OpKind,
    outputs: &'a Map<PortId, Schema>,
    hints: &'a TuneHints,
    #[serde(skip_serializing_if = "<[tl_graph::ActorId]>::is_empty")]
    actors: &'a [tl_graph::ActorId],
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    resume: bool,
}

pub(super) fn control(op: &OpNode, limit: usize) -> Result<Vec<u8>> {
    let request = Request {
        id: &op.id,
        kind: &op.kind,
        outputs: &op.outputs,
        hints: &op.hints,
        actors: &op.actors,
        resume: op.actor_parent().is_some(),
    };
    let mut buffer = ipc::Limited { out: Vec::new(), remaining: limit.min(CONTROL) };
    serde_json::to_writer(&mut buffer, &request).map_err(runtime)?;
    Ok(buffer.out)
}

pub(super) async fn read(socket: &mut UnixStream, limit: usize) -> Result<Vec<u8>> {
    let len = socket.read_u32().await.map_err(runtime)? as usize;
    if len == 0 || len > limit {
        return Err(runtime("invalid worker control size"));
    }
    let mut bytes = vec![0; len];
    socket.read_exact(&mut bytes).await.map_err(runtime)?;
    Ok(bytes)
}

pub(super) struct Turn<'a> {
    pub control: &'a [u8],
    pub input: Sealed,
    pub previous: Option<Vec<u8>>,
    pub cursors: tl_exec::Cursors,
    pub credit: &'a Arc<Semaphore>,
    pub limit: usize,
}

pub(super) struct Session {
    child: Process,
    socket: UnixStream,
    journal: super::actor::Journal,
}

pub(super) async fn eof(socket: &mut UnixStream) -> Result<()> {
    if socket.read(&mut [0]).await.map_err(runtime)? != 0 {
        return Err(runtime("unexpected data after worker completion"));
    }
    Ok(())
}

impl Session {
    async fn open(stage: &Stage, control: &[u8], actor: bool, previous: Option<Vec<u8>>) -> Result<Self> {
        let (child, mut socket) = stage.start(if actor { &["--session"] } else { &[] })?;
        socket.write_u32(control.len() as u32).await.map_err(runtime)?;
        socket.write_all(control).await.map_err(runtime)?;
        if let Some(state) = previous {
            if !actor || state.len() > CONTROL {
                return Err(runtime("invalid actor snapshot"));
            }
            socket.write_u32(state.len() as u32).await.map_err(runtime)?;
            socket.write_all(&state).await.map_err(runtime)?;
        }
        Ok(Self { child, socket, journal: Default::default() })
    }

    pub async fn finish(mut self) -> Result<Vec<u8>> {
        self.socket.shutdown().await.map_err(runtime)?;
        eof(&mut self.socket).await?;
        self.child.finish().await?;
        Ok(self.journal.into_bytes())
    }
}

impl Turn<'_> {
    pub async fn run(
        mut self,
        stage: &Stage,
        active: Option<Session>,
        actor: bool,
        sink: &mut CheckedOutput<'_, impl Output>,
    ) -> Result<Option<Session>> {
        let mut session = match active {
            Some(session) => session,
            None => Session::open(stage, self.control, actor, self.previous.take()).await?,
        };
        if !actor {
            self.exchange(&mut session.socket, sink, None).await?;
            session.child.finish().await?;
            return Ok(None);
        }
        let (mut socket, endpoint) = pair()?;
        tl_net::send_socket(&session.socket, &endpoint).await.map_err(runtime)?;
        drop(endpoint);
        self.exchange(&mut socket, sink, Some(&mut session.journal)).await?;
        Ok(Some(session))
    }

    async fn exchange(
        mut self,
        socket: &mut UnixStream,
        sink: &mut CheckedOutput<'_, impl Output>,
        mut journal: Option<&mut super::actor::Journal>,
    ) -> Result<()> {
        self.input.send(socket).await.map_err(runtime)?;
        let streaming = self.cursors.slots().len() > 0;
        if !streaming {
            socket.shutdown().await.map_err(runtime)?;
        }
        let actor = journal.is_some();
        loop {
            match Sealed::receive_tag(socket).await? {
                (b'F', Some(file)) if !actor || journal.is_some() => {
                    let batch = ipc::decode(file, self.credit, self.limit).await?;
                    sink.emit(output::emission(batch)?).await?;
                }
                (b'I', None) if streaming => {
                    let bytes = read(socket, CONTROL.min(self.limit)).await?;
                    let slot = std::str::from_utf8(&bytes).map_err(runtime)?;
                    let (mut batch, more) = self.cursors.pull(slot).await?;
                    if more {
                        batch
                            .schema_metadata_mut()
                            .insert("tl.more".into(), serde_json::to_string(&[slot]).map_err(runtime)?);
                    }
                    let limit = self.limit;
                    let file = tokio::task::spawn_blocking(move || ipc::encode(&batch, limit))
                        .await
                        .map_err(runtime)??;
                    file.send(socket).await.map_err(runtime)?;
                }
                (b'J', None) => {
                    let log = journal.take().ok_or_else(|| runtime("unexpected actor journal"))?;
                    let bytes = read(socket, self.limit.min(CONTROL)).await?;
                    log.append(bytes, sink.scopes())?;
                }
                (b'E', None) => {
                    let message = read(socket, self.limit.min(32768)).await?;
                    return Err(runtime(std::str::from_utf8(&message).map_err(runtime)?));
                }
                (b'D', None) => {
                    if journal.is_some() {
                        return Err(runtime("missing actor journal"));
                    }

                    let bytes = read(socket, self.limit.min(CONTROL)).await?;
                    output::finish(&bytes, sink.scopes(), sink.rows())?;
                    if streaming {
                        socket.shutdown().await.map_err(runtime)?;
                    }
                    return eof(socket).await;
                }
                _ => return Err(runtime("unexpected worker response")),
            }
        }
    }
}
