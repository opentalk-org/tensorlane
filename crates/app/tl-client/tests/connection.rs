//! What the client does about its connection, against a server that answers by script.
use serde_json::{Value, json};
use std::sync::{Arc, Mutex};
use tl_client::{Error, Kind, Project, connect};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
};

#[derive(Clone, Debug, Default)]
struct Asked {
    connection: usize,
    operation: String,
    token: String,
    key: Option<String>,
    body: String,
}
type Seen = Arc<Mutex<Vec<Asked>>>;
/// The status and lines of an answer to a request and its number. None hangs up.
type Script = fn(usize, &Asked) -> Option<(u16, Vec<Value>)>;

async fn serve(stream: TcpStream, connection: usize, seen: Seen, script: Script) -> std::io::Result<()> {
    let mut stream = BufReader::new(stream);
    loop {
        let (mut asked, mut length, mut line) = (Asked { connection, ..Asked::default() }, 0, String::new());
        if stream.read_line(&mut line).await? == 0 {
            return Ok(());
        }
        asked.operation =
            line.split(' ').nth(1).and_then(|path| path.rsplit('/').next()).unwrap_or_default().into();
        loop {
            line.clear();
            stream.read_line(&mut line).await?;
            let Some((name, value)) = line.trim_end().split_once(": ") else { break };
            match name.to_lowercase().as_str() {
                "content-length" => length = value.parse().expect("a length"),
                "authorization" => asked.token = value.into(),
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
        let head =
            format!("HTTP/1.1 {status} X\r\ntl-upload: inline\r\ncontent-length: {}\r\n\r\n", body.len());
        stream.write_all((head + &body).as_bytes()).await?;
    }
}

async fn project(script: Script) -> (Project, Seen) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("a free port");
    let address = format!("http://{}/demo", listener.local_addr().expect("bound"));
    let seen = Seen::default();
    let asked = seen.clone();
    tokio::spawn(async move {
        let mut connection = 0;
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(serve(stream, connection, asked.clone(), script));
            connection += 1;
        }
    });
    let db = connect(address).token("right").branch("dev").open().await.expect("no request yet");
    (db, seen)
}
fn seen(seen: &Seen) -> Vec<Asked> {
    seen.lock().expect("no panic while held").clone()
}
fn refused(code: &str) -> Value {
    json!({ "Failed": { "code": code, "message": "refused" } })
}
fn kind<T>(done: Result<T, Error>) -> (Kind, bool) {
    done.map_or_else(|error| (error.kind, error.may_have_happened), |_| panic!("expected an error"))
}

#[tokio::test]
async fn calls_share_one_connection_and_send_the_token() {
    let (db, asked) =
        project(|_, _| Some((200, vec![json!({ "Permissions": ["read"] }), json!("Done")]))).await;
    for _ in 0..5 {
        assert_eq!(db.permissions().await.unwrap().len(), 1);
    }
    let asked = seen(&asked);
    assert!(
        asked
            .iter()
            .all(|asked| asked.connection == 0 && asked.token == "Bearer right" && asked.key.is_none())
    );
    assert_eq!((asked.len(), asked[0].operation.as_str()), (5, "Permissions"));
}

#[tokio::test]
async fn an_answer_without_its_end_is_an_error() {
    let (db, _) = project(|_, _| Some((200, vec![json!({ "Permissions": ["read"] })]))).await;
    assert_eq!(kind(db.permissions().await), (Kind::ConnectionLost, false));
    assert_eq!(kind(db.secrets().set("A", "b").await), (Kind::ConnectionLost, true));
}

#[tokio::test]
async fn a_change_is_sent_again_only_where_it_happens_once() {
    let (db, asked) = project(|count, asked| match (asked.operation.as_str(), count) {
        ("Remove", _) | (_, 1) => None,
        (_, 2) => Some((503, vec![refused("Runtime")])),
        _ => Some((200, vec![json!("Done")])),
    })
    .await;
    db.secrets().set("A", "b").await.unwrap();
    let sent = seen(&asked);
    assert!(sent.len() == 3 && sent[0].key.is_some() && sent.iter().all(|asked| asked.key == sent[0].key));
    let preview = json!({ "project": "demo", "store": "", "store_id": "", "bytes": 0, "files": 0, "runs": 0,
        "branches": 0, "commits": 0, "live": false, "active_runs": [], "active_count": 0, "consumers": [], "token": "t" });
    let preview = serde_json::from_value(preview).unwrap();
    assert_eq!(kind(db.delete(Some(("demo", &preview)), false).await), (Kind::ConnectionLost, true));
    assert_eq!(seen(&asked).len(), 4);
}

#[tokio::test]
async fn an_actor_whose_session_ended_while_idle_is_opened_again() {
    let (db, asked) = project(|count, asked| {
        let next = json!({ "Continue": "s" });
        Some(match (asked.operation.as_str(), count) {
            ("OpenActor", _) => (200, vec![json!({ "Actor": { "methods": {} } }), next]),
            (_, 3) => (404, vec![refused("NotFound")]),
            _ => (200, vec![json!({ "Returned": 7 }), next]),
        })
    })
    .await;
    let echo = db.actor("flow.tlane:echo");
    assert_eq!(echo.call::<i64>("add", (1,)).await.unwrap(), 7);
    assert_eq!(echo.call::<i64>("add", (2,)).await.unwrap(), 7);
    let opened: Vec<_> = seen(&asked).into_iter().filter(|asked| asked.operation == "OpenActor").collect();
    let resume = |asked: &Asked| serde_json::from_str::<Value>(&asked.body).unwrap()["resume"].clone();
    assert_eq!(opened.iter().map(resume).collect::<Vec<_>>(), [false, true]);
}

#[tokio::test]
async fn watching_goes_on_after_the_last_change_seen() {
    let (db, asked) = project(|count, _| {
        let change = |commit: &str| {
            let delta = json!({ "commit_id": commit, "table": "t", "rows_added": 1, "rows_updated": 0, "rows_deleted": 0 });
            json!({ "Event": { "index": 0, "position": commit, "reply": { "Delta": delta } } })
        };
        // The first answer is cut after its first change.
        Some((200, if count == 1 { vec![change("c1")] } else { vec![change("c1"), change("c2")] }))
    })
    .await;
    let mut changes = db.table("flow.tlane:t").watch(None).await.unwrap();
    for commit in ["c1", "c2"] {
        assert_eq!(changes.next().await.unwrap().unwrap().commit_id, commit);
    }
    assert!(seen(&asked)[1].body.contains("\"since\":\"c1\""));
}
