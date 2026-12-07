//! Node data endpoint: `edge/`, `blob/`, and `actor/` streams.

use crate::Node;
use crate::host::Host;
use arrow_array::{ArrayRef, BinaryArray, RecordBatch, cast::AsArray};
use fg_link::{Link, Listener, Stream};
use fg_model::formats::blob_span;
use fg_model::ids::{GenId, TableId};
use fg_model::wire::{ActorCall, BlobGet, BlobInfo, Ended, Mark, Msg, Outcome};
use fg_model::{Error, Result};
use fg_store::objstore::Store;
use lance::deps::datafusion::arrow::buffer::{Buffer, OffsetBuffer};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use tokio::sync::{mpsc, oneshot};

const PIECE: u64 = 2 << 20;
const HOSTING: std::time::Duration = std::time::Duration::from_secs(30);

pub(crate) async fn serve(node: Arc<Node>, host: Arc<Host>, peers: Listener) -> Result<()> {
    loop {
        let link = peers.accept().await?;
        tokio::spawn(peer(node.clone(), host.clone(), link));
    }
}

async fn peer(node: Arc<Node>, host: Arc<Host>, link: Link) {
    while let Some(stream) = link.accept().await {
        let (node, host) = (node.clone(), host.clone());
        tokio::spawn(async move {
            let answer = match stream.name().split('/').next() {
                Some("edge") => edge(&host, &stream).await,
                Some("blob") => blob(&node, &stream).await,
                Some("actor") => actor(&host.actors, &stream).await,
                _ => Err(Error::NotFound(format!("stream {}: this node does not serve it", stream.name()))),
            };
            match answer {
                Ok(()) => stream.close().await,
                Err(e) => drop(stream.send(Msg::Failed(e.failure())).await),
            }
        });
    }
}

fn gens(name: &str) -> Result<(GenId, TableId, GenId)> {
    let parts: Vec<&str> = name.split('/').collect();
    let id = |g: &str| g.parse().map_err(|_| bad(name));
    match parts[..] {
        ["edge", writer, table, follower] => {
            Ok((GenId(id(writer)?), TableId(id(table)?), GenId(id(follower)?)))
        }
        _ => Err(bad(name)),
    }
}

fn bad(name: &str) -> Error {
    Error::Invalid(format!("stream {name}: expected edge/<writer gen>/<table>/<follower gen>"))
}

async fn edge(host: &Host, stream: &Stream) -> Result<()> {
    let (writer, table, generation) = gens(stream.name())?;
    let Some(Msg::Push(_)) = stream.recv().await? else {
        return Err(Error::Invalid(format!("stream {}: the first message is not Push", stream.name())));
    };
    let (mut started, deadline) = (host.started.subscribe(), tokio::time::Instant::now() + HOSTING);
    let input = loop {
        if let Some(input) = host.gens.lock().unwrap().get(&generation).cloned().flatten() {
            break input;
        }
        if tokio::time::timeout_at(deadline, started.changed()).await.is_err() {
            return Err(Error::NotFound(format!("generation {} reads no live input here", generation.0)));
        }
    };
    let opened = Msg::Mark(Mark::Advanced(fg_model::ids::Pos(vec![])));
    if input.send((writer, Some(table), opened, None)).await.is_err() {
        return Ok(());
    }
    let events = async || -> Result<()> {
        while let Some((msg, owed)) = stream.recv_owed().await? {
            if !matches!(msg, Msg::Rows { .. } | Msg::Void(_) | Msg::Mark(_)) {
                return Err(Error::Invalid(format!("stream {}: not an edge event", stream.name())));
            }
            if input.send((writer, Some(table), msg, Some(owed))).await.is_err() {
                break;
            }
        }
        Ok(())
    };
    let done = events().await;
    let outcome = done.as_ref().map_err(|e| Outcome::Failed(e.failure())).err();
    let end = outcome.map_or(Msg::Mark(Mark::End), |outcome| {
        Msg::Ended(Ended { generation: writer, last: vec![], outcome })
    });
    drop(input.send((writer, Some(table), end, None)).await);
    done
}

pub(crate) type LiveTx = tokio::sync::mpsc::Sender<crate::feed::inbox::Tagged>;

pub(crate) async fn tell(live: &Option<LiveTx>, (w, table): (GenId, Option<TableId>), m: Msg) {
    if let Some(live) = live {
        drop(live.send((w, table, m, None)).await);
    }
}

async fn blob(node: &Node, stream: &Stream) -> Result<()> {
    while let Some(msg) = stream.recv().await? {
        let Msg::BlobGet(get) = msg else { return Err(Error::Invalid("blob streams take BlobGet".into())) };
        send_blob(&node.store, Some(&node.puts), stream, get).await?;
    }
    Ok(())
}

#[derive(Clone)]
pub(crate) enum StagedBlob {
    Mem(Vec<u8>),
    File(Arc<tempfile::TempPath>, u64),
}

impl StagedBlob {
    #[cfg(test)]
    pub(crate) fn as_mem(&self) -> Option<&[u8]> {
        match self {
            StagedBlob::Mem(b) => Some(b),
            StagedBlob::File(..) => None,
        }
    }
}

pub(crate) type Puts = Arc<Mutex<std::collections::HashMap<String, StagedBlob>>>;

pub(crate) async fn stream_pack(
    store: Store,
    id: fg_model::ids::FileId,
    hash: String,
    path: Arc<tempfile::TempPath>,
) -> std::result::Result<fg_model::wire::PackFile, String> {
    use tokio::io::AsyncReadExt;
    let mut sp = fg_store::blobs::StreamPack::new(&store, id, hash).map_err(|e| e.to_string())?;
    let mut file = tokio::fs::File::open(&*path).await.map_err(|e| e.to_string())?;
    let mut buf = vec![0u8; PIECE as usize];
    loop {
        let n = file.read(&mut buf).await.map_err(|e| e.to_string())?;
        if n == 0 {
            break;
        }
        sp.push(bytes::Bytes::copy_from_slice(&buf[..n])).await.map_err(|e| e.to_string())?;
    }
    sp.finish(&store).await.map(|(pack, _)| pack).map_err(|e| e.to_string())
}

pub(crate) async fn past_blobs(stream: &Stream, blobs: Option<&(Store, Puts)>) -> Result<Option<Msg>> {
    loop {
        match (stream.recv().await?, blobs) {
            (Some(Msg::BlobGet(get)), Some((store, puts))) => {
                if let Err(e) = send_blob(store, Some(puts), stream, get).await {
                    stream.send(Msg::Failed(e.failure())).await?;
                }
            }
            (Some(Msg::BlobPut(put)), Some((_, puts))) => {
                if put.len > fg_store::blobs::OWN_PACK as u64 {
                    use std::io::Write;
                    let mut tmp = tempfile::NamedTempFile::new()
                        .map_err(|e| Error::Failed(format!("staging large blob: {e}")))?;
                    let (mut hasher, mut got) = (blake3::Hasher::new(), 0u64);
                    while got < put.len {
                        let Some(Msg::Batch(b)) = stream.recv().await? else {
                            return Err(Error::Invalid(
                                "a BlobPut's bytes come as Batch [data] pieces".into(),
                            ));
                        };
                        let data = b
                            .column(0)
                            .as_binary_opt::<i32>()
                            .ok_or_else(|| Error::Invalid("a blob piece is not binary".into()))?;
                        for d in data.iter().flatten() {
                            hasher.update(d);
                            tmp.write_all(d)
                                .map_err(|e| Error::Failed(format!("staging blob write: {e}")))?;
                            got += d.len() as u64;
                        }
                    }
                    let hash = hasher.finalize().to_hex().to_string();
                    if put.hash.as_ref().is_some_and(|h| *h != hash) {
                        return Err(Error::Invalid(format!("a BlobPut of {hash} named another hash")));
                    }
                    let path = Arc::new(tmp.into_temp_path());
                    puts.lock().unwrap().insert(hash, StagedBlob::File(path, got));
                } else {
                    let mut bytes = Vec::with_capacity(put.len as usize);
                    while (bytes.len() as u64) < put.len {
                        let Some(Msg::Batch(b)) = stream.recv().await? else {
                            return Err(Error::Invalid(
                                "a BlobPut's bytes come as Batch [data] pieces".into(),
                            ));
                        };
                        let data = b
                            .column(0)
                            .as_binary_opt::<i32>()
                            .ok_or_else(|| Error::Invalid("a blob piece is not binary".into()))?;
                        data.iter().flatten().for_each(|d| bytes.extend_from_slice(d));
                    }
                    let hash = fg_store::blobs::hash(&bytes);
                    if put.hash.as_ref().is_some_and(|h| *h != hash) {
                        return Err(Error::Invalid(format!("a BlobPut of {hash} named another hash")));
                    }
                    puts.lock().unwrap().insert(hash, StagedBlob::Mem(bytes));
                }
            }
            (m, _) => return Ok(m),
        }
    }
}

pub(crate) async fn send_blob(
    store: &Store,
    puts: Option<&Puts>,
    stream: &Stream,
    get: BlobGet,
) -> Result<()> {
    let BlobGet { hash, at, range } = get;
    if at.is_none()
        && let Some(staged) = puts.and_then(|p| p.lock().unwrap().get(&hash).cloned())
    {
        let len = match &staged {
            StagedBlob::Mem(raw) => raw.len() as u64,
            StagedBlob::File(_, l) => *l,
        };
        let range = range.start.min(len)..range.end.min(len);
        stream.send(Msg::BlobInfo(BlobInfo { hash, at: [0; 16], len })).await?;
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "data",
            arrow_schema::DataType::Binary,
            false,
        )]));
        match staged {
            StagedBlob::Mem(raw) => {
                let (mut from, end) = (range.start as usize, range.end as usize);
                while from < end {
                    let to = (from + PIECE as usize).min(end);
                    let data: ArrayRef = Arc::new(BinaryArray::from_vec(vec![&raw[from..to]]));
                    stream.send(Msg::Batch(RecordBatch::try_new(schema.clone(), vec![data])?)).await?;
                    from = to;
                }
            }
            StagedBlob::File(path, _) => {
                use tokio::io::{AsyncReadExt, AsyncSeekExt};
                let mut f = tokio::fs::File::open(&*path).await.map_err(|e| Error::Failed(e.to_string()))?;
                f.seek(std::io::SeekFrom::Start(range.start))
                    .await
                    .map_err(|e| Error::Failed(e.to_string()))?;
                let mut rem = (range.end - range.start) as usize;
                let mut buf = vec![0u8; PIECE.min(rem as u64) as usize];
                while rem > 0 {
                    let take = rem.min(buf.len());
                    let n = f.read(&mut buf[..take]).await.map_err(|e| Error::Failed(e.to_string()))?;
                    if n == 0 {
                        break;
                    }
                    let data: ArrayRef = Arc::new(BinaryArray::from_vec(vec![&buf[..n]]));
                    stream.send(Msg::Batch(RecordBatch::try_new(schema.clone(), vec![data])?)).await?;
                    rem -= n;
                }
            }
        }
        return stream.send(Msg::Mark(Mark::End)).await;
    }
    let (at, len, src) = if let Some(at) = at {
        let span = blob_span(&at);
        (at, span.len, Err(span))
    } else if let Some((p, len)) = standalone_blob(store, &hash).await? {
        ([0; 16], len, Ok(p))
    } else {
        let span = fg_store::blobs::locate_any(store, &hash)
            .await?
            .ok_or_else(|| Error::NotFound(format!("blob {hash}")))?;
        (fg_model::formats::blob_at(span), span.len, Err(span))
    };
    let range = range.start.min(len)..range.end.min(len);
    stream.send(Msg::BlobInfo(BlobInfo { hash, at, len })).await?;
    let mut from = range.start;
    while from < range.end {
        let to = (from + PIECE).min(range.end);
        let bytes = match &src {
            Ok(path) => store.get(path, from..to).await?,
            Err(span) => fg_store::blobs::read(store, *span, from..to).await?,
        };
        let lengths = OffsetBuffer::from_lengths([bytes.len()]);
        let data: ArrayRef = Arc::new(BinaryArray::new(lengths, Buffer::from(bytes), None));
        stream.send(Msg::Batch(RecordBatch::try_from_iter([("data", data)])?)).await?;
        from = to;
    }
    stream.send(Msg::Mark(Mark::End)).await
}

async fn standalone_blob(store: &Store, hash: &str) -> Result<Option<(object_store::path::Path, u64)>> {
    let Ok(k) = fg_store::blobs::key(hash) else { return Ok(None) };
    let path = object_store::path::Path::from(fg_model::edge::blob_standalone_path(k));
    Ok(store.head(&path).await?.map(|len| (path, len)))
}

pub(crate) type ActorAsk = (ActorCall, oneshot::Sender<Msg>);

#[derive(Default)]
pub(crate) struct Actors(Mutex<BTreeMap<String, Hosted>>, tokio::sync::Notify);

type Hosted = (GenId, String, mpsc::Sender<ActorAsk>);

impl Actors {
    pub(crate) fn open(&self, name: &str, generation: GenId, ticket: &str) -> mpsc::Receiver<ActorAsk> {
        let (asks, queue) = mpsc::channel(crate::actor::CALLS);
        self.0.lock().unwrap().insert(name.to_owned(), (generation, ticket.to_owned(), asks));
        (self.1.notify_waiters(), queue).1
    }

    async fn hosted(&self, name: &str) -> Option<Hosted> {
        let deadline = tokio::time::Instant::now() + HOSTING;
        loop {
            let opened = self.1.notified();
            if let Some(hosted) = self.0.lock().unwrap().get(name) {
                return Some(hosted.clone());
            }
            tokio::time::timeout_at(deadline, opened).await.ok()?;
        }
    }

    pub(crate) fn close(&self, generation: GenId) {
        self.0.lock().unwrap().retain(|_, a| a.0 != generation);
    }
}

async fn actor(actors: &Actors, stream: &Stream) -> Result<()> {
    let (name, ticket) = match stream.name().split('/').collect::<Vec<_>>()[..] {
        ["actor", name, _seq, ticket] => (name.to_owned(), ticket.to_owned()),
        _ => {
            return Err(Error::Invalid(format!(
                "stream {}: expected actor/<name>/<seq>/<ticket>",
                stream.name()
            )));
        }
    };
    let served = calls(actors, stream, &name, &ticket).await;
    actors.0.lock().unwrap().retain(|n, a| !(n == &name && a.1 == ticket));
    served
}

async fn calls(actors: &Actors, stream: &Stream, name: &str, ticket: &str) -> Result<()> {
    let gone = || Error::NotFound(format!("actor {name}: not hosted on this node"));
    let (order, mut answers) = mpsc::channel::<oneshot::Receiver<Msg>>(crate::actor::CALLS);
    let forward = async move {
        while let Some(msg) = stream.recv().await? {
            let Msg::ActorCall(call) = msg else {
                return Err(Error::Invalid("actor streams take ActorCall".into()));
            };
            let asks = match actors.hosted(name).await.ok_or_else(gone)? {
                (_, t, asks) if t == ticket => asks,
                _ => return Err(Error::Invalid(format!("actor {name}: wrong ticket"))),
            };
            let (reply, answer) = oneshot::channel();
            asks.send((call, reply)).await.map_err(|_| gone())?;
            order.send(answer).await.map_err(|_| gone())?;
        }
        Ok(())
    };
    let ended = || Msg::Error {
        type_name: "FieldgraphError".into(),
        message: format!("actor {name}: the job was cancelled or its lease was lost during the call"),
        traceback: String::new(),
    };
    let reply = async {
        while let Some(answer) = answers.recv().await {
            stream.send(answer.await.unwrap_or_else(|_| ended())).await?;
        }
        Ok::<_, Error>(())
    };
    let (forwarded, replied) = tokio::join!(forward, reply);
    forwarded.and(replied)
}

impl Node {
    pub async fn keep_worker(&self, lang: &str, name: &str) -> Result<()> {
        self.procs.keep(name);
        let launch = crate::env::Launch {
            name: Some(name.into()),
            hidden: self.host.guard.hidden(),
            ..Default::default()
        };
        (self.procs.give(self.procs.take_in(lang, &launch).await?), Ok(())).1
    }

    pub fn stopped(&self) -> bool {
        *self.host.stop.borrow()
    }
}

#[cfg(test)]
#[path = "tests/serve.rs"]
mod tests;
