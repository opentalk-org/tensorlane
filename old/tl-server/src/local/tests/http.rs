//! `api.sock` answers the same operations as `host.sock`, over HTTP.
use super::*;
use http_body_util::{BodyExt, Full};
use hyper::{Request, body::Bytes, client::conn::http1};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use tl_repo::Repository;

const ARROW: &str = "application/vnd.apache.arrow.stream";

struct Host {
    dir: tempfile::TempDir,
    stop: tokio::sync::oneshot::Sender<()>,
    task: tokio::task::JoinHandle<Result<()>>,
}

struct Client(http1::SendRequest<Full<Bytes>>);

impl Host {
    /// A project named `demo` with one editable table, `flow.tlane:samples`.
    async fn start(idle: Option<Duration>) -> Result<Self> {
        let dir = tempfile::tempdir().unwrap();
        let checkout = dir.path().join("demo");
        fs::create_dir(&checkout).unwrap();
        let repo = init_repo(&checkout)?;
        fs::write(repo.join("flow.tlane"), "external samples: { x: int }\n").unwrap();
        let files = tl_repo::GitRepository::open(&repo)?.working_tree(&Default::default())?;
        let roots = tl_lang::allocate_roots(&files, &Default::default(), &mut |_| "a".repeat(64))?;
        let root = &roots["flow.tlane:samples"];
        let lock =
            format!("[roots.\"flow.tlane:samples\"]\nid = \"{}\"\nschema = \"{}\"\n", root.id, root.schema);
        fs::write(repo.join("tl.lock"), lock).unwrap();

        let store = dir.path().join("store");
        fs::create_dir(&store).unwrap();
        fs::set_permissions(&store, fs::Permissions::from_mode(0o700)).unwrap();
        let lock = acquire(&store)?.unwrap();
        let (project, cleanup) = open_at(&store, false, repo, None).await?;
        let project =
            project.with_cleanup(cleanup).with_query_node(Arc::new(tl_node::query_worker(256 << 20, 2)?));
        let binding = bind(&store, lock)?;
        let (stop, stopped) = tokio::sync::oneshot::channel();
        let (local, releases) = session::http::Local::new(LocalRegistry::new(project, &store, false))?;
        let shutdown = async { drop(stopped.await) };
        let task = tokio::spawn(serve_sessions(binding, local, releases, false, None, idle, shutdown));
        Ok(Host { dir, stop, task })
    }

    fn store(&self) -> std::path::PathBuf {
        self.dir.path().join("store")
    }

    async fn connect(&self) -> Client {
        let socket = tokio::net::UnixStream::connect(self.store().join("api.sock")).await.unwrap();
        let (sender, connection) = http1::handshake(TokioIo::new(socket)).await.unwrap();
        tokio::spawn(connection);
        Client(sender)
    }

    /// The source an SDK names for the checkout as it is.
    fn source(&self) -> Value {
        let repo = tl_repo::GitRepository::open(&self.dir.path().join("demo")).unwrap();
        serde_json::to_value(repo.working_tree(&Default::default()).unwrap().preview()).unwrap()
    }

    fn append(&self) -> Value {
        json!({
            "source": self.source(), "path": "flow.tlane", "name": "samples", "action": "Append",
            "branch": "main", "local_branch": null, "user_branch": null, "locked": false,
        })
    }

    async fn close(self) -> Result<()> {
        let store = self.store();
        self.stop.send(()).unwrap();
        self.task.await.unwrap()?;
        assert!(!store.join("api.sock").exists() && !store.join("host.sock").exists());
        Ok(())
    }
}

impl Client {
    async fn send(&mut self, path: &str, accept: &str, body: String) -> (u16, String, Bytes) {
        self.0.ready().await.unwrap();
        let request = Request::post(path).header("host", "tl").header("accept", accept);
        let answer = self.0.send_request(request.body(Full::new(body.into())).unwrap()).await.unwrap();
        let mime = answer.headers()["content-type"].to_str().unwrap().to_owned();
        (answer.status().as_u16(), mime, answer.into_body().collect().await.unwrap().to_bytes())
    }

    /// The status and every JSON line of the answer.
    async fn call(&mut self, operation: &str, body: String) -> (u16, Vec<Value>) {
        let (status, _, body) = self.send(&format!("/v1/demo/{operation}"), "*/*", body).await;
        let lines = body.split(|&b| b == b'\n').filter(|line| !line.is_empty());
        (status, lines.map(|line| serde_json::from_slice(line).unwrap()).collect())
    }

    async fn sql(&mut self, statement: &str) -> (u16, Vec<Value>) {
        self.call("Sql", query(statement)).await
    }
}

fn query(statement: &str) -> String {
    let parameters = json!({"positional": [], "named": {}});
    json!({"branch": "main", "query": {"statement": statement, "parameters": parameters}, "pin": null})
        .to_string()
}

#[tokio::test(flavor = "multi_thread")]
async fn one_connection_edits_and_reads_with_exact_integers() -> Result<()> {
    let host = Host::start(None).await?;
    let mut client = host.connect().await;
    let edit = host.append();
    let exact = (1i64 << 53) - 1;
    let rows = format!("{{\"x\":{exact}}}\n{{\"x\":\"{}\"}}\n{{\"x\":\"{}\"}}\n", exact + 1, i64::MIN);
    let (status, lines) = client.call("Edit", format!("{edit}\n{rows}")).await;
    assert_eq!((status, &lines[0]["Edited"]["rows"]), (200, &json!(3)), "{lines:?}");
    assert_eq!(lines[1], "Done");

    let statement = "SELECT x FROM \"flow.tlane:samples\" ORDER BY x";
    let (status, lines) = client.sql(statement).await;
    assert_eq!((status, &lines[0]["Columns"][0]["type"]), (200, &json!("Int64")), "{lines:?}");
    let rows = json!([{"x": i64::MIN.to_string()}, {"x": exact}, {"x": (exact + 1).to_string()}]);
    assert_eq!((&lines[1]["Rows"], &lines[2]), (&rows, &json!("Done")));

    // Arrow is the engine's own stream, with nothing around it.
    let (status, mime, body) = client.send("/v1/demo/Sql", ARROW, query(statement)).await;
    assert_eq!((status, mime.as_str()), (200, ARROW));
    let reader = arrow_ipc::reader::StreamReader::try_new(&*body, None).map_err(runtime)?;
    assert_eq!(reader.map(|batch| batch.unwrap().num_rows()).sum::<usize>(), 3);

    // No rows still names the columns.
    let (_, lines) = client.sql("SELECT x FROM \"flow.tlane:samples\" WHERE false").await;
    assert_eq!((lines[0]["Columns"][0]["name"].as_str(), lines.last().unwrap()), (Some("x"), &json!("Done")));
    host.close().await
}

#[tokio::test(flavor = "multi_thread")]
async fn refusals_have_a_status_and_leave_the_connection_usable() -> Result<()> {
    let host = Host::start(None).await?;
    let mut client = host.connect().await;
    let health = json!({"watch": false}).to_string();
    for (operation, body, expected) in [
        ("Nothing", "", 404),
        ("StepDown", "", 404),
        ("Health", "{\"watch\": false, \"watched\": 1}", 400),
        ("Health", "{", 400),
        // The name is the only operation a body can hold.
        ("Health", "{\"watch\":false},\"Resources\":null", 400),
    ] {
        let (status, lines) = client.call(operation, body.into()).await;
        assert_eq!(status, expected, "{operation} {body}: {lines:?}");
        assert!(lines[0]["Failed"].is_object(), "{lines:?}");
    }
    let (status, lines) = client.sql("SELECT * FROM missing").await;
    assert!((400..500).contains(&status) && lines.len() == 1, "{status} {lines:?}");
    let (status, _, _) = client.send("/v1/other/Health", "*/*", health.clone()).await;
    assert_eq!(status, 404);
    let (status, _, _) = client.send("/v1/demo/Health", ARROW, health.clone()).await;
    assert_eq!(status, 400);
    let (status, lines) = client.call("Health", health).await;
    assert_eq!((status, lines.last().unwrap()), (200, &json!("Done")), "{lines:?}");
    host.close().await
}

#[tokio::test(flavor = "multi_thread")]
async fn an_idle_connection_does_not_keep_the_owner_but_a_subscription_does() -> Result<()> {
    let host = Host::start(Some(Duration::from_millis(300))).await?;
    let mut client = host.connect().await;
    client.0.ready().await.unwrap();
    let watch = Request::post("/v1/demo/Health").body(Full::new("{\"watch\":true}".into())).unwrap();
    let mut answer = client.0.send_request(watch).await.unwrap();
    assert!(answer.frame().await.unwrap().is_ok());
    tokio::time::sleep(Duration::from_millis(900)).await;
    assert!(!host.task.is_finished(), "an open answer is a client");
    drop((answer, client));
    let idle = host.connect().await;
    tokio::time::timeout(Duration::from_secs(5), host.task).await.expect("an idle owner exits").unwrap()?;
    drop(idle);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn large_answers_stream_whole_in_both_encodings() -> Result<()> {
    let host = Host::start(None).await?;
    let mut client = host.connect().await;
    // Far more than one frame, window or shared-memory threshold.
    let count = 200_000;
    let rows: String = (0..count).map(|x| format!("{{\"x\":{x}}}\n")).collect();
    let (status, lines) = client.call("Edit", format!("{}\n{rows}", host.append())).await;
    assert_eq!((status, &lines[0]["Edited"]["rows"]), (200, &json!(count)), "{lines:?}");
    let statement = "SELECT x, repeat('é', 40) AS text FROM \"flow.tlane:samples\"";
    let (_, lines) = client.sql(statement).await;
    let rows: Vec<_> = lines.iter().filter_map(|line| line["Rows"].as_array()).flatten().collect();
    let sum = |values: &mut dyn Iterator<Item = i64>| values.sum::<i64>();
    let expected = (0..count).sum::<i64>();
    assert_eq!(rows.len() as i64, count);
    assert_eq!(sum(&mut rows.iter().map(|row| row["x"].as_i64().unwrap())), expected);
    assert_eq!(rows[7]["text"], "é".repeat(40));
    assert_eq!(lines.last().unwrap(), "Done");

    let (_, _, body) = client.send("/v1/demo/Sql", ARROW, query(statement)).await;
    assert!(body.len() > 16 << 20, "{}", body.len());
    let reader = arrow_ipc::reader::StreamReader::try_new(&*body, None).map_err(runtime)?;
    let mut values = Vec::new();
    for batch in reader {
        let batch = batch.map_err(runtime)?;
        let column = batch.column(0).as_any().downcast_ref::<arrow_array::Int64Array>().unwrap();
        values.extend(column.values().iter().copied());
    }
    assert_eq!((values.len() as i64, sum(&mut values.into_iter())), (count, expected));
    host.close().await
}

#[tokio::test(flavor = "multi_thread")]
async fn numbers_json_cannot_hold_arrive_as_text_also_inside_lists() -> Result<()> {
    let host = Host::start(None).await?;
    let mut client = host.connect().await;
    let statement = "SELECT CAST('NaN' AS DOUBLE) AS a, CAST('-inf' AS DOUBLE) AS b, 0.5 AS c, \
                     CAST(NULL AS DOUBLE) AS d, make_array(9007199254740993) AS e";
    let (status, lines) = client.sql(statement).await;
    let row = json!([{"a": "NaN", "b": "-Infinity", "c": 0.5, "d": null, "e": ["9007199254740993"]}]);
    assert_eq!((status, &lines[1]["Rows"]), (200, &row), "{lines:?}");
    host.close().await
}

#[tokio::test(flavor = "multi_thread")]
async fn an_upload_cut_short_changes_nothing() -> Result<()> {
    use tokio::io::AsyncWriteExt;
    let host = Host::start(None).await?;
    let mut raw = tokio::net::UnixStream::connect(host.store().join("api.sock")).await.unwrap();
    let edit = format!("{}\n{{\"x\":1}}\n", host.append());
    let head =
        format!("POST /v1/demo/Edit HTTP/1.1\r\nhost: tl\r\ncontent-length: {}\r\n\r\n", edit.len() + 100);
    raw.write_all((head + &edit).as_bytes()).await.unwrap();
    raw.shutdown().await.unwrap();
    drop(raw);
    let mut client = host.connect().await;
    let (_, lines) = client.call("Branches", String::new()).await;
    assert!(!lines.iter().any(|line| line["Branch"].is_object()), "{lines:?}");
    // The whole upload does commit, so the check above can fail.
    assert_eq!(client.call("Edit", edit).await.0, 200);
    let (_, lines) = client.call("Branches", String::new()).await;
    assert_eq!(lines[0]["Branch"]["name"], "main", "{lines:?}");
    host.close().await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_token_is_never_ignored() -> Result<()> {
    let host = Host::start(None).await?;
    let mut client = host.connect().await;
    client.0.ready().await.unwrap();
    let request = Request::post("/v1/demo/Resources").header("authorization", "Bearer x");
    let answer = client.0.send_request(request.body(Full::default()).unwrap()).await.unwrap();
    assert_eq!(answer.status(), 403);
    host.close().await
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_subscription_says_why_and_an_open_one_ends_with_the_owner() -> Result<()> {
    let host = Host::start(None).await?;
    let mut client = host.connect().await;
    let subscribe = |table: &str| json!({"branch": "main", "table": table, "since": null}).to_string();
    let (_, lines) = client.call("Subscribe", subscribe("flow.tlane:missing")).await;
    assert!(lines.len() == 1 && lines[0]["Failed"].is_object(), "{lines:?}");

    let watch = Request::post("/v1/demo/Health").body(Full::new("{\"watch\":true}".into())).unwrap();
    client.0.ready().await.unwrap();
    let mut open = client.0.send_request(watch).await.unwrap();
    assert!(open.frame().await.unwrap().is_ok());
    let started = std::time::Instant::now();
    host.close().await?;
    assert!(started.elapsed() < Duration::from_secs(2), "{:?}", started.elapsed());
    // Cut off without a last line, so an SDK resumes at the successor.
    let rest = open.into_body().collect().await;
    assert!(rest.is_err() || !rest.unwrap().to_bytes().ends_with(b"\"Done\"\n"));
    Ok(())
}
