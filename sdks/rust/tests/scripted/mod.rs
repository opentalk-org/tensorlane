//! A server that answers by script.
#![allow(dead_code, reason = "each test file uses a part of it")]
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use tl_client::{Error, Kind, Project, connect};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
};

#[derive(Clone, Debug, Default)]
pub struct Asked {
    pub connection: usize,
    pub host: String,
    pub operation: String,
    pub token: String,
    pub key: Option<String>,
    pub content: String,
    pub body: String,
}
pub type Seen = Arc<Mutex<Vec<Asked>>>;
/// The status and lines of an answer to a request and its number. None hangs up.
pub type Script = fn(usize, &Asked) -> Option<(u16, Vec<Value>)>;

async fn serve(stream: TcpStream, connection: usize, seen: Seen, script: Script) -> std::io::Result<()> {
    let mut stream = BufReader::new(stream);
    loop {
        let (mut asked, mut length, mut line) = (Asked { connection, ..Asked::default() }, 0, String::new());
        if stream.read_line(&mut line).await? == 0 {
            return Ok(());
        }
        let upload = if line.contains("/v1/direct/") { "direct" } else { "inline" };
        asked.operation =
            line.split(' ').nth(1).and_then(|path| path.rsplit('/').next()).unwrap_or_default().into();
        loop {
            line.clear();
            stream.read_line(&mut line).await?;
            let Some((name, value)) = line.trim_end().split_once(": ") else { break };
            match name.to_lowercase().as_str() {
                "content-length" => length = value.parse().expect("a length"),
                "host" => asked.host = value.into(),
                "authorization" => asked.token = value.into(),
                "content-type" => asked.content = value.into(),
                "idempotency-key" => asked.key = Some(value.into()),
                _ => {}
            }
        }
        let mut body = vec![0; length];
        stream.read_exact(&mut body).await?;
        asked.body = String::from_utf8_lossy(&body).into_owned();
        let count = {
            let mut seen = seen.lock().expect("no panic while held");
            seen.push(asked.clone());
            seen.len()
        };
        let Some((status, lines)) = script(count, &asked) else { return Ok(()) };
        let body: String = lines.iter().map(|line| format!("{line}\n")).collect();
        let head = format!(
            "HTTP/1.1 {status} X\r\ntl-upload: {upload}\r\nETag: e\r\ncontent-length: {}\r\n\r\n",
            body.len()
        );
        stream.write_all((head + &body).as_bytes()).await?;
    }
}

/// The address without a project.
pub async fn listen(script: Script) -> (String, Seen) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("a free port");
    let address = format!("http://{}", listener.local_addr().expect("bound"));
    let seen = Seen::default();
    let asked = seen.clone();
    tokio::spawn(async move {
        let mut connection = 0;
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(serve(stream, connection, asked.clone(), script));
            connection += 1;
        }
    });
    (address, seen)
}

pub async fn project(script: Script) -> (Project, Seen) {
    let (address, seen) = listen(script).await;
    let db = connect(address + "/demo").token("right").branch("dev").open().await.expect("no request yet");
    (db, seen)
}
pub fn seen(seen: &Seen) -> Vec<Asked> {
    seen.lock().expect("no panic while held").clone()
}
pub fn refused(code: &str) -> Value {
    json!({ "Failed": { "code": code, "message": "refused" } })
}
pub fn kind<T>(done: Result<T, Error>) -> (Kind, bool) {
    done.map_or_else(|error| (error.kind, error.may_have_happened), |_| panic!("expected an error"))
}
