//! `/v1/projects/dependencies` and `/v1/projects/impact` over HTTP, as the Workbench calls
//! them: origin, method and project are all checked before any work.
use super::super::projects::{IMPACT, MAP, serve_on};
use crate::local::{
    Embedded,
    workbench::{LocalProject, Owners},
};
use http_body_util::{BodyExt, Full};
use hyper::{Request, body::Bytes};
use hyper_util::rt::TokioIo;
use serde_json::Value;
use tl_core::{Result, invalid};
use tokio::net::{TcpListener, TcpStream};

pub(in crate::session::ui) fn embedded() -> Embedded {
    Embedded {
        launch: |_| Err(invalid("no runs in this test")),
        build: tl_node::build,
        actor: |_, _, _, _| Box::pin(async { Err(invalid("no actors in this test")) }),
        node: |_| Err(invalid("no owners open in this test")),
        gateways: |_, _, _, _, _| Box::pin(async { Err(tl_core::invalid("no gateways in this test")) }),
    }
}

pub(in crate::session::ui) fn refuse(
    _: std::path::PathBuf,
    _: std::path::PathBuf,
    _: String,
    _: tl_api::Visitors,
) -> crate::local::AttachFuture {
    Box::pin(async { Err(invalid("no attachable owner in this test")) })
}

/// One request on its own connection; the status and the body as text.
pub(in crate::session::ui) async fn send(
    host: &str,
    method: &str,
    path: &str,
    origin: Option<&str>,
    body: &str,
) -> (u16, String) {
    let stream = TcpStream::connect(host).await.unwrap();
    let (mut sender, connection) = hyper::client::conn::http1::handshake(TokioIo::new(stream)).await.unwrap();
    tokio::spawn(connection);
    let mut request = Request::builder().method(method).uri(path).header("host", host);
    if let Some(value) = origin {
        request = request.header("origin", value);
    }
    let response =
        sender.send_request(request.body(Full::new(Bytes::from(body.to_owned()))).unwrap()).await.unwrap();
    let status = response.status().as_u16();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8_lossy(&bytes).into_owned())
}

/// The one record of an answer.
pub(in crate::session::ui) fn record(body: &str) -> Value {
    let (record, end) = body.split_once('\n').unwrap();
    assert_eq!(end.trim(), "\"Done\"", "{body}");
    serde_json::from_str(record).unwrap()
}

#[tokio::test]
async fn dependency_routes_check_origin_method_and_project() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("plain");
    std::fs::create_dir(&root).unwrap();
    let project = LocalProject {
        name: "plain".into(),
        store: Some(root.join(".tensorlane")),
        root,
        branch: "main".into(),
    };
    let (_stop, stopped) = tokio::sync::watch::channel(());
    let owners = Owners::new(vec![project], embedded(), refuse, None, Default::default(), stopped)?;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let host = listener.local_addr().unwrap().to_string();
    let origin = format!("https://{host}");
    let server = serve_on(&owners, listener);
    let client = async {
        for path in [MAP, IMPACT] {
            assert_eq!(send(&host, "POST", path, Some("null"), "{}").await.0, 403, "{path} opaque origin");
            assert_eq!(
                send(&host, "POST", path, Some("http://other.invalid"), "{}").await.0,
                403,
                "{path} cross-origin"
            );
            assert_eq!(send(&host, "GET", path, Some(&origin), "").await.0, 400, "{path} by GET");
        }
        let (status, body) = send(&host, "POST", MAP, None, "{}").await;
        assert_eq!(status, 200, "{body}");
        let map = record(&body);
        assert_eq!(map["projects"][0]["name"], "plain", "{map}");
        assert_eq!(map["edges"], serde_json::json!([]));
        let (status, body) = send(&host, "POST", IMPACT, Some(&origin), r#"{"project":"absent"}"#).await;
        assert_eq!((status, body.contains("unknown project")), (404, true), "{body}");
        let (status, _) = send(&host, "POST", IMPACT, Some(&origin), "not json").await;
        assert_eq!(status, 400);
        // A known project without consumers plans nothing and opens no store.
        let (status, body) = send(&host, "POST", IMPACT, Some(&origin), r#"{"project":"plain"}"#).await;
        assert_eq!(status, 200, "{body}");
        let answer = record(&body);
        assert_eq!(answer["projects"], serde_json::json!([]), "{answer}");
        assert!(!dir.path().join("plain/.tensorlane").exists());
    };
    tokio::select! {
        served = server => panic!("the server stopped: {served:?}"),
        () = client => {}
    }
    Ok(())
}
