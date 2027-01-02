//! A Workbench inside the program answers like one on disk.
use std::collections::BTreeMap;
use std::sync::Arc;

use reqwest::Method;
use tl_server::{Assets, Door, Kek, Registry, Server, ServerConfig};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use crate::host::{KEY, Memory, OPERATOR};

const ETAG: &str = "\"00c0de\"";
const FILES: &[(&str, &[u8])] = &[
    ("assets/preact.LICENSE", b"MIT"),
    ("assets/tlane.wasm", b"\0asm"),
    ("highlights.scm", b"(comment)"),
    ("session.js", b"let session"),
    ("workbench/index.html", b"<p>hello"),
    ("workbench/sdk/index.js", b"let sdk"),
    ("workbench/theme/base.css", b"p {}"),
    ("workbench/views/custom/frame.html", b"<p>frame"),
];

async fn serve(assets: Assets) -> String {
    let registry = Registry::new(Arc::new(Memory::default()), &Kek::new(&KEY), Some(OPERATOR)).unwrap();
    let server = Server::new(ServerConfig {
        kek: Kek::new(&KEY),
        registry,
        projects: Vec::new(),
        listed: Vec::new(),
        catalog: None,
        admission: None,
        visitors: None,
        assets: Some(assets),
        url: None,
    })
    .unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(server.serve(Door::Tcp(listener, None), std::future::pending()));
    format!("http://{address}")
}

struct Answer {
    status: u16,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

async fn ask(method: Method, url: String, known: Option<&str>) -> Answer {
    let mut request = reqwest::Client::new().request(method, url);
    if let Some(tag) = known {
        request = request.header("if-none-match", tag);
    }
    let answer = request.send().await.unwrap();
    let text = |value: &reqwest::header::HeaderValue| value.to_str().unwrap().to_owned();
    let headers = answer.headers().iter().map(|(name, value)| (name.to_string(), text(value))).collect();
    Answer { status: answer.status().as_u16(), headers, body: answer.bytes().await.unwrap().to_vec() }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_embedded_workbench_answers_like_a_checkout() {
    let checkout = tempfile::tempdir().unwrap();
    for (served, bytes) in FILES {
        let path = match served.strip_prefix("workbench/sdk/") {
            Some(name) => format!("sdks/js/{name}"),
            None if *served == "highlights.scm" => format!("editors/tree-sitter-tlane/queries/{served}"),
            None => format!("ui/{served}"),
        };
        let path = checkout.path().join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, bytes).unwrap();
    }
    for apps in [false, true] {
        let with = |mut assets: Assets| {
            assets.apps = apps;
            assets
        };
        let disk = serve(with(Assets::of(&checkout.path().join("ui")))).await;
        let inside = serve(with(Assets::embedded(FILES, ETAG))).await;
        for (path, status) in [
            ("/", 200),
            ("/index.html", 200),
            ("/workbench/index.html", 200),
            ("/workbench/sdk/index.js", 200),
            ("/workbench/theme/base.css", 200),
            ("/workbench/views/custom/frame.html", 200),
            ("/workbench/views/custom/%66rame.html", 200),
            ("/highlights.scm", 200),
            ("/assets/tlane.wasm", 200),
            ("/session.js", 200),
            ("/mode.json", 200),
            ("/assets/preact.LICENSE", 404),
            ("/workbench", 404),
            ("/workbench/", 404),
            ("//session.js", 404),
            ("/assets/..%2fsession.js", 404),
            ("/..%2fsession.js", 404),
            ("/session.js%00", 404),
            ("/missing.js", 404),
        ] {
            for method in [Method::GET, Method::HEAD, Method::POST] {
                let [mut a, mut b] = [
                    ask(method.clone(), format!("{disk}{path}"), None).await,
                    ask(method.clone(), format!("{inside}{path}"), None).await,
                ];
                for answer in [&mut a, &mut b] {
                    answer.headers.remove("date");
                    let tagged = answer.headers.remove("etag").is_some();
                    assert_eq!(tagged, answer.status == 200 && path != "/mode.json", "{method} {path}");
                }
                assert_eq!(a.status, if method == Method::POST { 405 } else { status }, "{method} {path}");
                assert_eq!((a.status, a.headers, a.body), (b.status, b.headers, b.body), "{method} {path}");
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_embedded_workbench_is_kept_until_it_changes() {
    let url = serve(Assets::embedded(FILES, ETAG)).await;
    let first = ask(Method::GET, format!("{url}/"), None).await;
    assert_eq!((first.status, &first.body[..]), (200, &b"<p>hello"[..]));
    for (name, value) in [
        ("etag", ETAG),
        ("cache-control", "no-cache"),
        ("x-content-type-options", "nosniff"),
        ("content-type", "text/html; charset=utf-8"),
        ("content-length", "8"),
    ] {
        assert_eq!(first.headers[name], value);
    }
    assert!(first.headers["content-security-policy"].contains("frame-ancestors 'none'"));
    for name in ["frame.html", "%66rame.html"] {
        let frame = ask(Method::GET, format!("{url}/workbench/views/custom/{name}"), None).await;
        assert_eq!(frame.body, b"<p>frame");
        assert!(frame.headers["content-security-policy"].starts_with("sandbox allow-scripts;"), "{name}");
    }
    let script = ask(Method::GET, format!("{url}/session.js"), None).await;
    assert_eq!(script.headers["content-security-policy"], first.headers["content-security-policy"]);

    let head = ask(Method::HEAD, format!("{url}/"), None).await;
    assert!(head.status == 200 && head.body.is_empty() && head.headers["content-length"] == "8");
    for method in [Method::GET, Method::HEAD] {
        let same = ask(method.clone(), format!("{url}/"), Some(ETAG)).await;
        assert!(same.status == 304 && same.body.is_empty() && same.headers["etag"] == ETAG, "{method}");
        assert_eq!(ask(method, format!("{url}/"), Some("\"other\"")).await.status, 200);
    }
}

/// Clients shorten such paths before they send them, so these go out as they are.
#[tokio::test(flavor = "multi_thread")]
async fn an_embedded_workbench_has_no_other_way_to_a_file() {
    let url = serve(Assets::embedded(FILES, ETAG)).await;
    let address = url.trim_start_matches("http://");
    for (path, status) in [
        ("/session.js", "200"),
        ("/../session.js", "404"),
        ("/workbench/../session.js", "404"),
        ("//session.js", "404"),
        ("/workbench//index.html", "404"),
        ("/./session.js", "404"),
    ] {
        let mut socket = TcpStream::connect(address).await.unwrap();
        let request = format!("GET {path} HTTP/1.1\r\nhost: localhost\r\nconnection: close\r\n\r\n");
        socket.write_all(request.as_bytes()).await.unwrap();
        let mut answer = String::new();
        socket.read_to_string(&mut answer).await.unwrap();
        assert_eq!(answer.split(' ').nth(1), Some(status), "{path}: {answer}");
    }
}

#[test]
fn embedded_files_are_in_order_and_only_once() {
    const UNSORTED: &[(&str, &[u8])] = &[("b.js", b""), ("a.js", b"")];
    const TWICE: &[(&str, &[u8])] = &[("a.js", b"1"), ("a.js", b"2")];
    for files in [UNSORTED, TWICE] {
        assert!(std::panic::catch_unwind(|| Assets::embedded(files, ETAG)).is_err());
    }
    assert!(Assets::embedded(FILES, ETAG).has_page());
    assert!(!Assets::embedded(&[], ETAG).has_page());
}
