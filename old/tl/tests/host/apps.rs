//! Apps, the Workbench and `tl` commands of one project share its owner:
//! whichever starts first, none takes the store from the others.
use super::*;

struct App {
    child: Workbench,
    socket: PathBuf,
    token: String,
}

fn declare(project: &Path) {
    let manifest = project.join("tl.toml");
    let mut text = fs::read_to_string(&manifest).unwrap_or_default();
    text.push_str("\n[app.reader]\nread = [\"pipeline.tlane:samples\"]\n");
    fs::write(manifest, text).unwrap();
}

fn start(project: &Path, home: &Path) -> App {
    let mut child = Workbench(
        cli(project, home).args(["--json", "app", "run", "reader"]).stdout(Stdio::piped()).spawn().unwrap(),
    );
    let mut line = String::new();
    BufReader::new(child.0.stdout.take().unwrap()).read_line(&mut line).unwrap();
    let ready: serde_json::Value = serde_json::from_str(&line).unwrap();
    let text = |key: &str| ready[key].as_str().unwrap().to_owned();
    assert_eq!(text("project"), "a");
    App { socket: text("url").strip_prefix("unix:").unwrap().into(), token: text("token"), child }
}

/// The answer to a query by the holder of an app's token, or None while no
/// owner answers.
fn ask(socket: &Path, token: &str, statement: &str) -> Option<String> {
    let mut stream = std::os::unix::net::UnixStream::connect(socket).ok()?;
    let query =
        serde_json::json!({ "statement": statement, "parameters": { "positional": [], "named": {} } });
    let body = serde_json::json!({ "branch": "main", "query": query, "pin": null }).to_string();
    write!(
        stream,
        "POST /v1/a/Sql HTTP/1.1\r\nHost: localhost\r\nAuthorization: Bearer {token}\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .ok()?;
    let mut reply = String::new();
    stream.read_to_string(&mut reply).ok()?;
    (!reply.is_empty()).then_some(reply)
}

impl App {
    fn sql(&self, statement: &str) -> Option<String> {
        ask(&self.socket, &self.token, statement)
    }

    fn reads(&self) -> bool {
        self.sql(COUNT).is_some_and(|reply| reply.starts_with("HTTP/1.1 200"))
    }
}

/// Waits until the owner of the socket refuses a token.
async fn refused(socket: &Path, token: &str) {
    let deadline = Instant::now() + LIMIT;
    while !ask(socket, token, COUNT).is_some_and(|reply| reply.starts_with("HTTP/1.1 403")) {
        assert!(Instant::now() < deadline, "the app's token outlived it");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

const COUNT: &str = "SELECT count(*) AS n FROM \"pipeline.tlane:samples\"";

#[tokio::test]
async fn an_app_and_a_workbench_share_one_owner() {
    let (_scan, base, a) = project();
    let store = a.join(".tensorlane");
    declare(&a);
    let run = cli(&a, &base).args(["--json", "run", "pipeline.tlane:samples"]).output().unwrap();
    assert!(run.status.success(), "{}", String::from_utf8_lossy(&run.stderr));
    stop_host(&store).await;

    // The Workbench owns the store; the app joins it.
    let (ui, origin) = open_workbench(&base);
    opened(&origin);
    assert_eq!(owner_pid(&store).await as u32, ui.0.id());
    let app = start(&a, &base);
    assert_eq!(owner_pid(&store).await as u32, ui.0.id(), "the app left the owner in place");
    assert!(app.reads());
    opened(&origin);
    assert!(sql(&a, &base, &[]).status.success());
    // It still reads only what it is granted, with its own token.
    let denied = app.sql("SELECT * FROM \"pipeline.tlane:other\"").unwrap();
    assert!(denied.starts_with("HTTP/1.1 403"), "{denied}");

    // The Workbench closes: the app keeps its token on a new owner.
    drop(ui);
    let deadline = Instant::now() + LIMIT;
    while !app.reads() {
        assert!(Instant::now() < deadline, "the app did not reach a new owner");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let host = owner_pid(&store).await;
    assert_ne!(host as u32, app.child.0.id(), "an app never owns the store");

    // A Workbench opened after the app attaches to the same owner.
    let (ui, origin) = open_workbench(&base);
    opened(&origin);
    assert_eq!(owner_pid(&store).await, host);
    assert!(app.reads());

    // Its owner dies without a word, and the next one honours the token too.
    assert!(Command::new("kill").args(["-KILL", &host.to_string()]).status().unwrap().success());
    let deadline = Instant::now() + LIMIT;
    while !app.reads() {
        assert!(Instant::now() < deadline, "the app did not reach the owner after a crash");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // A second one has a token of its own. Stopping an app, or killing its
    // launcher, ends that token and nothing else.
    let other = start(&a, &base);
    assert_ne!(other.token, app.token);
    let App { child, socket, token } = app;
    drop(child);
    refused(&socket, &token).await;
    assert!(other.reads());
    let App { mut child, token, .. } = other;
    child.0.kill().unwrap();
    child.0.wait().unwrap();
    refused(&socket, &token).await;
    let left = cli(&a, &base).args(["--json", "auth", "token", "ls"]).output().unwrap();
    assert!(left.status.success() && !String::from_utf8_lossy(&left.stdout).contains("reader"), "{left:?}");
    opened(&origin);
    drop(ui);
    stop_host(&store).await;
}

/// Answers GET with its process ID and POST with the body, or stops at once.
const PAGE: &str = r#"
import http.server, os, sys
if os.path.basename(__file__) == "broken.py":
    print("starting"); raise SystemExit("no model file")
class Page(http.server.BaseHTTPRequestHandler):
    def reply(self, body):
        self.send_response(200); self.send_header("Content-Length", str(len(body))); self.end_headers(); self.wfile.write(body)
    def do_GET(self): self.reply(str(os.getpid()).encode())
    def do_POST(self): self.reply(self.rfile.read(int(self.headers["Content-Length"])))
http.server.ThreadingHTTPServer((os.environ["HOST"], int(os.environ["PORT"])), Page).serve_forever()
"#;

/// One HTTP exchange: the whole reply, or None when nothing listens.
fn send(address: &str, method: &str, path: &str, origin: Option<&str>, body: &str) -> Option<String> {
    let mut stream = std::net::TcpStream::connect(address).ok()?;
    let origin = origin.map(|origin| format!("Origin: {origin}\r\n")).unwrap_or_default();
    write!(
        stream,
        "{method} {path} HTTP/1.1\r\nHost: {address}\r\n{origin}Content-Type: application/json\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
    .ok()?;
    let mut reply = String::new();
    stream.read_to_string(&mut reply).ok()?;
    Some(reply)
}

fn content(reply: &str) -> &str {
    reply.split_once("\r\n\r\n").unwrap().1
}

/// The app's state after a change to it.
fn program(window: &str, change: &str, name: &str) -> serde_json::Value {
    let body = serde_json::json!({ "name": name, "branch": "main", "change": change }).to_string();
    let reply = send(window, "POST", "/v1/a/Program", None, &body).unwrap();
    let line = content(&reply).lines().find(|line| line.starts_with("{\"Program\"")).expect(&reply);
    serde_json::from_str::<serde_json::Value>(line).unwrap()["Program"].take()
}

async fn gone(pid: &str) {
    let deadline = Instant::now() + LIMIT;
    while Path::new(&format!("/proc/{pid}")).exists() {
        assert!(Instant::now() < deadline, "app {pid} outlived its Workbench");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[tokio::test]
async fn a_workbench_starts_isolates_and_stops_apps() {
    let (_scan, base, a) = project();
    let store = a.join(".tensorlane");
    let mut manifest = fs::read_to_string(a.join("tl.toml")).unwrap_or_default();
    for name in ["page", "broken"] {
        fs::write(a.join(format!("{name}.py")), PAGE).unwrap();
        manifest.push_str(&format!("\n[app.{name}]\nentry = \"{name}.py\"\n"));
    }
    fs::write(a.join("tl.toml"), manifest).unwrap();
    let run = cli(&a, &base).args(["--json", "run", "pipeline.tlane:samples"]).output().unwrap();
    assert!(run.status.success(), "{}", String::from_utf8_lossy(&run.stderr));
    stop_host(&store).await;

    let (ui, origin) = open_workbench(&base);
    let window = origin.strip_prefix("http://").unwrap().to_owned();
    let ask = |change: &str, name: &str| program(&window, change, name);
    let failure = |name: &str| {
        let answer = ask("Start", name);
        assert!(answer["error"].is_string(), "{answer}");
        answer["output"].to_string()
    };

    // A failed start says why, in the app's own words and without its token.
    let broken = failure("broken");
    assert!(broken.contains("no model file") && broken.contains("starting"), "{broken}");
    assert!(!broken.contains("tl_"), "{broken}");
    let unknown = failure("--help");
    assert!(unknown.contains("not declared"), "{unknown}");

    // Starting twice gives the one app, whose own requests work unchanged.
    let port = ask("Start", "page")["port"].as_u64().unwrap();
    assert_eq!(ask("Start", "page")["port"], port);
    assert_eq!(owner_pid(&store).await as u32, ui.0.id(), "no private host was started for it");
    let page = format!("127.0.0.1:{port}");
    let pid = content(&send(&page, "GET", "/", None, "").unwrap()).to_owned();
    assert_eq!(content(&send(&page, "POST", "/api/echo", None, "typed").unwrap()), "typed");

    // The app's origin and an opaque one are refused everywhere in the window.
    for foreign in [format!("http://{page}"), "null".to_owned()] {
        for (path, body) in [
            ("/v1/a/PlanFingerprint", r#"{"branch":"main"}"#),
            ("/v1/a/Program", r#"{"branch":"main","name":"page","change":"Stop"}"#),
            ("/v1/a/Remove", "{}"),
            ("/v1/projects", "{}"),
            ("/screen/tabs", "{}"),
        ] {
            let reply = send(&window, "POST", path, Some(&foreign), body).unwrap();
            assert!(reply.starts_with("HTTP/1.1 403"), "{foreign} {path}: {reply}");
        }
    }

    // Stop ends the app and its port; a new start works.
    assert!(ask("Stop", "page")["port"].is_null());
    gone(&pid).await;
    assert!(send(&page, "GET", "/", None, "").is_none());
    let running =
        |port: u64| content(&send(&format!("127.0.0.1:{port}"), "GET", "/", None, "").unwrap()).to_owned();
    let pid = running(ask("Start", "page")["port"].as_u64().unwrap());

    // Closing the window ends its apps, and none starts a private host.
    drop(ui);
    gone(&pid).await;
    assert!(UnixStream::connect(store.join("host.sock")).await.is_err());

    // So does a window that is killed.
    let (ui, origin) = open_workbench(&base);
    let window = origin.strip_prefix("http://").unwrap();
    let started = program(window, "Start", "page");
    let pid = running(started["port"].as_u64().unwrap());
    assert!(Command::new("kill").args(["-KILL", &ui.0.id().to_string()]).status().unwrap().success());
    gone(&pid).await;
    drop(ui);
    stop_host(&store).await;
}
