//! `tl __actor`: one actor of a local project, called over a socket by whoever has its ticket. Each call goes
//! through the engine, so the state is in the store before the answer is out.
mod wire;

use std::fs::File;
use std::path::{Path, PathBuf};
use std::pin::pin;
use std::time::Duration;

use futures_util::future::BoxFuture;
use futures_util::{FutureExt, StreamExt, stream};
use serde_json::value::RawValue;
use serde_json::{Value, json};
use tempfile::TempDir;
use tl_api::{ActorPeer, OpenActor, Source};
use tl_cli::LocalProject;
use tl_core::{Error, Map, Result, Set, digest, invalid, raw_hash, runtime};
use tl_engine::{ActorInvoke, ActorReply, Engine, Feed};
use tl_graph::ActorId;
use tl_leaf::{ActorMethod, Passing, actor_methods};
use tl_run::Caller;
use tl_server::{Sources, Vault, check_peer, named_actor, random_token};
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader, ReadHalf, WriteHalf};
use tokio::net::{UnixListener, UnixStream};
use tokio::sync::mpsc;

use crate::keys::vault;
use crate::paths::{cache, lock_file, private_dir, private_socket};
use crate::project::Project;
use crate::source::blocking;
use wire::{Call, Streamed, json, parse, receive, send, value};

const TICKET: usize = 32;
/// For the client to connect and to show its ticket. Until then nobody else can have the lifetime.
const PATIENCE: Duration = Duration::from_secs(60);
/// Bytes that a client can use as the address of a socket.
const ADDRESS: usize = 107;

/// A socket that is gone when this is dropped.
struct Address {
    path: PathBuf,
    /// Only where the usual place has too long a name.
    _dir: Option<TempDir>,
}

impl Address {
    /// `usual`, or a short name in a directory that only this user may enter.
    fn choose(usual: PathBuf) -> Result<Self> {
        if usual.as_os_str().len() <= ADDRESS {
            return Ok(Self { path: usual, _dir: None });
        }
        let short = |parent: &Path| {
            let dir = tempfile::Builder::new().prefix("tl-").tempdir_in(parent).ok()?;
            let path = dir.path().join("sock");
            (path.as_os_str().len() <= ADDRESS).then_some(Self { path, _dir: Some(dir) })
        };
        let found = short(&std::env::temp_dir()).or_else(|| short(Path::new("/tmp")));
        found.ok_or_else(|| runtime("no directory has a name that is short enough for a socket"))
    }
}

impl Drop for Address {
    fn drop(&mut self) {
        let _none = std::fs::remove_file(&self.path);
    }
}

type Reader = ReadHalf<BufReader<UnixStream>>;
type Writer = WriteHalf<BufReader<UnixStream>>;

struct Session {
    project: Project,
    vault: Vault,
    caller: Caller,
    actor: ActorId,
    lifetime: String,
    methods: Map<String, ActorMethod>,
    secrets: Set<String>,
    /// Number of the next call.
    position: u64,
    /// Where the client connects.
    address: Address,
    /// Nobody else advances this lifetime meanwhile.
    _lock: File,
}

/// Listen for the one client that gets the ticket. The future serves it.
pub async fn open(
    project: Project,
    local: &LocalProject,
    request: OpenActor<Source>,
) -> Result<(ActorPeer, BoxFuture<'static, Result<()>>)> {
    let branch = request.branch.unwrap_or_else(|| local.branch.clone());
    let frozen = project.sources().freeze(&branch, &request.source, &Map::new()).await?;
    let (name, actor) = named_actor(&frozen.compilation.names.actors, &request.name)?;
    let (spec, tree) = project.catalog.actor(actor).await?;
    let secrets: Set<_> = spec.call.secret_names().into_iter().map(str::to_owned).collect();
    let methods = blocking(move || {
        actor_methods(&tl_leaf::Sources::new(&*tree.view)?, &spec.call.file, &spec.call.symbol)
    });
    let methods = methods.await?;
    let caller = Caller::unlimited("local", project.store.id.clone());
    let lifetime = digest("actor-lifetime", [&caller.principal, &branch, name, &request.lifetime]);

    let dir = cache()?.join("actors");
    private_dir(&dir)?;
    // Lifetimes of other stores may have equal names.
    let place = dir.join(&digest("actor-place", [&project.store.id.0, &lifetime])[..32]);
    let lock = lock_file(&place.with_extension("lock"))?;
    if lock.try_lock().is_err() {
        return Err(invalid("somebody else holds this lifetime of the actor"));
    }
    let known = project.store.actor_position(&lifetime).await?;
    let position = match (known, request.resume) {
        (Some(_), Some(false)) => return Err(invalid("this lifetime of the actor exists already")),
        (None, Some(true)) => return Err(Error::NotFound("this lifetime of the actor has no state".into())),
        (Some((of, _)), _) if of != *actor => {
            return Err(invalid("the actor changed since this lifetime began"));
        }
        (known, _) => known.map_or(0, |(_, seq)| seq),
    };
    let vault = vault(&project.store)?;
    vault.grants(&secrets).await?;
    let actor = actor.clone();
    let address = Address::choose(place.with_extension("sock"))?;
    let listener = private_socket(&address.path)?;
    let ticket = random_token()?[..TICKET].to_owned();
    let reach = address.path.to_str().ok_or_else(|| invalid("HOME is not UTF-8"))?.to_owned();
    let session =
        Session { project, vault, caller, actor, lifetime, methods, secrets, position, address, _lock: lock };
    let peer = ActorPeer { address: reach, ticket: ticket.clone(), route: None };
    Ok((peer, session.serve(listener, ticket).boxed()))
}

/// Python's `inspect.Parameter.kind`.
fn kind(passing: Passing, rest: bool) -> u8 {
    match (passing, rest) {
        (Passing::Positional, false) => 0,
        (Passing::Either, _) => 1,
        (Passing::Positional, true) => 2,
        (Passing::Keyword, false) => 3,
        (Passing::Keyword, true) => 4,
    }
}

/// Wait for the client and what it shows as its ticket. Nobody else can connect afterwards.
async fn meet(listener: UnixListener, path: &Path) -> Result<(BufReader<UnixStream>, [u8; TICKET])> {
    let (socket, _) = listener.accept().await.map_err(runtime)?;
    drop(listener);
    let _none = std::fs::remove_file(path);
    check_peer(&socket)?;
    let mut socket = BufReader::new(socket);
    let mut given = [0; TICKET];
    socket.read_exact(&mut given).await.map_err(runtime)?;
    Ok((socket, given))
}

impl Session {
    async fn serve(mut self, listener: UnixListener, ticket: String) -> Result<()> {
        let path = self.address.path.clone();
        let met = tokio::time::timeout(PATIENCE, meet(listener, &path)).await;
        let (mut socket, given) = met.map_err(|_| runtime("the client of the actor never came"))??;
        // Equal hashes, so that the time says nothing about the ticket.
        if raw_hash(&given) != raw_hash(ticket.as_bytes()) {
            return Err(Error::PermissionDenied("the client of the actor has another ticket".into()));
        }
        socket.write_all(&self.position.to_be_bytes()).await.map_err(runtime)?;
        send(&mut socket, b'M', &self.signatures()?).await?;
        let mut start = [0];
        if socket.read(&mut start).await.map_err(runtime)? == 0 {
            return Ok(());
        }
        if start != *b"S" {
            return Err(invalid("a local actor repeats no earlier answers, start the session with S"));
        }
        let (mut reader, mut writer) = tokio::io::split(socket);
        while let Some((tag, body)) = receive(&mut reader).await? {
            match tag {
                b'C' => self.call(&mut writer, parse(&body)?, None).await?,
                b'N' => {
                    let Streamed(seq, method, args, kwargs, field) = parse(&body)?;
                    self.call(&mut writer, Call(seq, method, args, kwargs), Some((field, &mut reader)))
                        .await?;
                }
                _ => return Err(invalid("a client of a local actor sends calls, and values for them")),
            }
        }
        Ok(())
    }

    fn signatures(&self) -> Result<Vec<u8>> {
        let methods = self.methods.iter().map(|(name, method)| {
            let params = method.params.iter();
            let params = params
                .map(|param| json!([param.name, kind(param.passing, param.rest), param.default.is_some()]));
            (name.clone(), json!({ "params": params.collect::<Vec<_>>() }))
        });
        serde_json::to_vec(&methods.collect::<Map<_, _>>()).map_err(runtime)
    }

    /// Answer one call. The values of the parameter in `input` come over the socket while the method runs.
    async fn call(
        &mut self,
        socket: &mut Writer,
        call: Call,
        input: Option<(String, &mut Reader)>,
    ) -> Result<()> {
        let Call(seq, method, args, kwargs) = call;
        if seq != self.position {
            return Err(invalid(format!("expected call {} of the actor, not {seq}", self.position)));
        }
        self.position += 1;
        let Some(yields) = self.methods.get(&method).map(|method| method.yields) else {
            if let Some((_, reader)) = input {
                send(socket, b'Q', b"0").await?;
                feed(reader, None).await?;
            }
            let missing = format!("the actor has no method {method}");
            return send(socket, b'E', &json([&json!(seq), &json!("AttributeError"), &json!(missing)])?)
                .await;
        };
        // Read again for each call, so that a replaced value is gone at once.
        let secrets = self.vault.grants(&self.secrets).await?;
        let key = (!secrets.is_empty()).then(|| self.vault.checkpoint_key(&self.actor, &secrets));
        let invoke = ActorInvoke {
            secrets,
            checkpoint_key: key.transpose()?,
            actor: self.actor.clone(),
            lifetime: self.lifetime.clone(),
            method,
            payload: serde_json::to_vec(&(args, kwargs)).map_err(runtime)?,
        };
        let fed = input.is_some();
        let outcome = match input {
            None => self.project.engine.invoke_actor(&self.caller, invoke).await,
            Some((field, reader)) => self.stream(socket, seq, invoke, field, reader).await?,
        };
        let payload = match outcome {
            Ok(reply) => reply.payload,
            Err(Error::Call(message)) => {
                let (kind, message) = tl_server::raised(&message);
                return send(socket, b'E', &json([&json!(seq), &json!(kind), &json!(message)])?).await;
            }
            Err(error) => return Err(error),
        };
        // What a method with a feed yields is out already.
        if fed || !yields {
            let value: &RawValue = serde_json::from_slice(&payload).map_err(runtime)?;
            return send(socket, b'V', &serde_json::to_vec(&(seq, value)).map_err(runtime)?).await;
        }
        let values: Vec<&RawValue> = serde_json::from_slice(&payload).map_err(runtime)?;
        for value in values {
            yielded(socket, seq, value.get().as_bytes()).await?;
        }
        send(socket, b'V', &json([&json!(seq), &Value::Null])?).await
    }

    /// Run a call between its values and what it yields. The outer error is one of the socket. Afterwards the
    /// client is at its next call.
    async fn stream(
        &self,
        socket: &mut Writer,
        seq: u64,
        invoke: ActorInvoke,
        field: String,
        reader: &mut Reader,
    ) -> Result<Result<ActorReply>> {
        // One value waits while the last one is used, which slows both sides.
        let (give, values) = mpsc::channel(1);
        let (say, mut said) = mpsc::channel(1);
        let yields = move |value: Vec<u8>| {
            let say = say.clone();
            async move { say.send(value).await.map_err(|_| runtime("the client of the actor left")) }.boxed()
        };
        let values = stream::unfold(values, |mut values| async { Some((values.recv().await?, values)) });
        let fed = Feed { field, values: values.boxed(), yields: Box::new(yields) };
        let call = self.project.engine.feed_actor(&self.caller, invoke, fed);
        let mut input = pin!(feed(reader, Some(give)).fuse());
        let mut ended = false;
        let answer = {
            let mut call = pin!(call);
            loop {
                tokio::select! {
                    // What it yielded comes before its result.
                    biased;
                    Some(value) = said.recv() => yielded(socket, seq, &value).await?,
                    done = &mut input, if !ended => {
                        done?;
                        ended = true;
                    }
                    answer = &mut call => break answer,
                }
            }
        };
        while let Ok(value) = said.try_recv() {
            yielded(socket, seq, &value).await?;
        }
        if !ended {
            send(socket, b'Q', b"0").await?;
            input.await?;
        }
        Ok(answer)
    }
}

async fn yielded(socket: &mut Writer, seq: u64, value: &[u8]) -> Result<()> {
    let value: &RawValue = serde_json::from_slice(value).map_err(runtime)?;
    send(socket, b'Y', &serde_json::to_vec(&(seq, value)).map_err(runtime)?).await
}

/// Hand on the values of a call until the client says that there are no more. Those that nobody takes are dropped.
async fn feed(reader: &mut Reader, give: Option<mpsc::Sender<Result<Vec<u8>>>>) -> Result<()> {
    loop {
        match receive(reader).await? {
            Some((b'I', body)) => {
                let value = value(&body)?;
                if let Some(give) = &give {
                    let _unused = give.send(Ok(value)).await;
                }
            }
            Some((b'Z', _)) => return Ok(()),
            Some(_) => return Err(invalid("expected values for the call of an actor, or their end")),
            None => return Err(runtime("the client of the actor left in the middle of a call")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_client_can_reach_an_actor_below_a_long_home() {
        let dir = tempfile::tempdir().unwrap();
        let usual = dir.path().join("a.sock");
        assert_eq!(Address::choose(usual.clone()).unwrap().path, usual);
        let long = Address::choose(dir.path().join("h".repeat(120)).join("a.sock")).unwrap();
        assert!(long.path.as_os_str().len() <= ADDRESS);
        let _listener = std::os::unix::net::UnixListener::bind(&long.path).unwrap();
        std::os::unix::net::UnixStream::connect(&long.path).unwrap();
        let place = long.path.parent().unwrap().to_owned();
        drop(long);
        assert!(!place.exists(), "nothing is left");
    }
}
