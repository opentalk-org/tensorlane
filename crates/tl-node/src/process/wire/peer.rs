//! Worker processes of a lease: one per call or one kept for the session.
use super::CONTROL;
use crate::process::stage::{Process, Stage};
use tl_core::{Map, Result, runtime};
use tl_graph::ActorId;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;

pub(super) struct Peer {
    pub(super) child: Process,
    pub(super) socket: UnixStream,
}

#[derive(Default)]
pub(crate) struct Session {
    pub(super) peer: Option<Peer>,
    pub(super) journals: Map<ActorId, crate::process::actor::Journal>,
    pub(super) retained: usize,
}

pub(crate) async fn eof(socket: &mut UnixStream) -> Result<()> {
    if socket.read(&mut [0]).await.map_err(runtime)? != 0 {
        return Err(runtime("unexpected data after worker completion"));
    }
    Ok(())
}

pub(super) async fn snapshot(socket: &mut UnixStream, state: &[u8]) -> Result<()> {
    if state.len() > CONTROL {
        return Err(runtime("invalid actor snapshot"));
    }
    socket.write_u32(state.len() as u32).await.map_err(runtime)?;
    socket.write_all(state).await.map_err(runtime)
}

impl Peer {
    pub(super) async fn open(
        stage: &Stage,
        control: &[u8],
        session: bool,
        previous: Option<Vec<u8>>,
    ) -> Result<Self> {
        let (child, mut socket) = stage.start(if session { &["--session"] } else { &[] }).await?;
        socket.write_u32(control.len() as u32).await.map_err(runtime)?;
        socket.write_all(control).await.map_err(runtime)?;
        if let Some(state) = previous {
            if !session {
                return Err(runtime("actor snapshot outside session"));
            }
            snapshot(&mut socket, &state).await?;
        }
        Ok(Self { child, socket })
    }

    async fn finish(mut self) -> Result<()> {
        self.socket.shutdown().await.map_err(runtime)?;
        eof(&mut self.socket).await?;
        self.child.finish().await
    }
}

impl Session {
    fn drain(&mut self) -> Map<ActorId, Vec<u8>> {
        self.retained = 0;
        std::mem::take(&mut self.journals).into_iter().map(|(a, j)| (a, j.into_bytes())).collect()
    }
    pub async fn finish(mut self) -> Result<Map<ActorId, Vec<u8>>> {
        if let Some(peer) = self.peer.take() {
            peer.finish().await?;
        }
        Ok(self.drain())
    }
}
