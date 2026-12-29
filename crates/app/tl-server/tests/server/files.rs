//! Uploads, and the links that open them.
use reqwest::{Method, Response};
use serde_json::{Value, json};
use tl_api::{Access, Permission};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::host::{Host, OPERATOR, Options, may};
use crate::rig::soon;

async fn host() -> Host {
    Host::with(Options { source: "external clips: { key id: int, sound: blob? }\n", ..Options::default() })
        .await
}

/// Append a row with this file.
async fn refer(host: &Host, id: u32, descriptor: &Value) -> (u16, String) {
    let bytes: Vec<u8> = serde_json::from_value(descriptor.clone()).unwrap();
    let file: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
    let head = json!({"source": "Current", "path": "a.tlane", "name": "clips", "branch": "main",
        "action": "Append", "data_only": true});
    let row = json!({ "id": id, "sound": { "file": file } });
    host.post(Some(OPERATOR), "/v1/demo/Edit", format!("{head}\n{row}\n")).await
}

async fn put(host: &Host, token: &str, length: usize, data: Vec<u8>) -> (u16, Value) {
    let body = [json!({ "length": length }).to_string().as_bytes(), b"\n", &data].concat();
    let sent = reqwest::Client::new().post(format!("{}/v1/demo/BlobPut", host.address));
    first(sent.bearer_auth(token).body(body).send().await.unwrap()).await
}

/// The status and the first record of an answer.
async fn first(answer: Response) -> (u16, Value) {
    let status = answer.status().as_u16();
    let text = answer.text().await.unwrap();
    (status, serde_json::from_str(text.lines().next().unwrap()).unwrap())
}

async fn sign(host: &Host, token: &str, descriptor: &Value, ttl_s: u64) -> (u16, Value) {
    let ask = json!({ "descriptor": descriptor, "ttl_s": ttl_s }).to_string();
    let (status, answer) = host.post(Some(token), "/v1/demo/BlobSign", ask).await;
    (status, serde_json::from_str(answer.lines().next().unwrap()).unwrap())
}

async fn get(host: &Host, project: &str, ticket: &str, range: Option<&str>) -> Response {
    let request =
        reqwest::Client::new().request(Method::GET, format!("{}/v1/{project}/File/{ticket}", host.address));
    let request = match range {
        Some(range) => request.header("range", range),
        None => request,
    };
    request.send().await.unwrap()
}

fn header<'a>(answer: &'a Response, name: &str) -> Option<&'a str> {
    answer.headers().get(name).map(|value| value.to_str().unwrap())
}

#[tokio::test(flavor = "multi_thread")]
async fn an_upload_is_stored_and_a_link_opens_it() {
    let host = host().await;
    // Not text, and with line breaks of its own.
    let data = [&b"RIFF\n\n\0\0WAVEfmt "[..], &[0xff; 100]].concat();
    let (status, answer) = put(&host, OPERATOR, data.len(), data.clone()).await;
    assert_eq!(status, 200, "{answer}");
    let blob = &answer["Blob"];
    assert_eq!((&blob["length"], blob["descriptor"].as_array().unwrap().len()), (&json!(data.len()), 52));
    let hash: String = blob["descriptor"].as_array().unwrap()[..32]
        .iter()
        .map(|byte| format!("{:02x}", byte.as_u64().unwrap()))
        .collect();
    assert_eq!(blob["hash"], hash);
    assert_eq!(sign(&host, OPERATOR, &blob["descriptor"], 60).await.0, 404, "no table has it yet");
    let (status, answer) = refer(&host, 1, &blob["descriptor"]).await;
    assert_eq!(status, 200, "{answer}");
    let mut absent = blob["descriptor"].clone();
    absent[0] = json!(absent[0].as_u64().unwrap() ^ 1);
    let (status, answer) = refer(&host, 2, &absent).await;
    assert_eq!(status, 404, "nobody stored it: {answer}");

    let (status, answer) = sign(&host, OPERATOR, &blob["descriptor"], 60).await;
    assert_eq!(status, 200, "{answer}");
    let media = &answer["SignedMedia"];
    assert_eq!(media["length"], data.len());
    let ticket = media["ticket"].as_str().unwrap();
    let whole = get(&host, "demo", ticket, None).await;
    assert_eq!((whole.status().as_u16(), header(&whole, "content-type")), (200, Some("audio/wav")));
    assert_eq!(header(&whole, "accept-ranges"), Some("bytes"));
    assert_eq!(whole.bytes().await.unwrap(), data);
    for (range, part, bytes) in [
        ("bytes=5-7", "bytes 5-7/116", &data[5..8]),
        ("bytes=100-", "bytes 100-115/116", &data[100..]),
        ("bytes=-3", "bytes 113-115/116", &data[113..]),
        ("bytes=110-999", "bytes 110-115/116", &data[110..]),
    ] {
        let answer = get(&host, "demo", ticket, Some(range)).await;
        assert_eq!((answer.status().as_u16(), header(&answer, "content-range")), (206, Some(part)));
        assert_eq!(answer.bytes().await.unwrap(), bytes, "{range}");
    }
    let beyond = get(&host, "demo", ticket, Some("bytes=116-")).await;
    assert_eq!((beyond.status().as_u16(), header(&beyond, "content-range")), (416, Some("bytes */116")));
    // A replica has the same key, and another project another store.
    assert_eq!(get(&host, "other", ticket, None).await.status(), 401);
    let forged = format!("{}{}", &ticket[..ticket.len() - 1], if ticket.ends_with('0') { 1 } else { 0 });
    for wrong in [&*forged, "", "00", "..%2f..%2fsecret"] {
        assert_eq!(get(&host, "demo", wrong, None).await.status(), 401, "{wrong}");
    }
    let clips = host.client(OPERATOR).await;
    clips.table("a.tlane:clips").delete(&[json!({ "id": 1 })]).await.unwrap();
    let still = get(&host, "demo", ticket, None).await;
    assert_eq!(still.bytes().await.unwrap(), data, "the version of the link still has it");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_upload_needs_the_right_to_edit_before_anybody_reads_it() {
    let host = host().await;
    let viewer = host.token(may(&[Permission::Read])).await;
    let (status, answer) = put(&host, &viewer, 5, vec![7; 5]).await;
    assert_eq!((status, &answer["Failed"]["code"]), (403, &json!("PermissionDenied")), "{answer}");
    // Somebody who sends all of a large one at once still gets to read why.
    let (status, answer) = put(&host, &viewer, 30_000_000, vec![7; 30_000_000]).await;
    assert_eq!((status, &answer["Failed"]["code"]), (403, &json!("PermissionDenied")), "{answer}");
    // The answer comes long before the end of it.
    let mut socket = TcpStream::connect(host.address.trim_start_matches("http://")).await.unwrap();
    let head = "POST /v1/demo/BlobPut HTTP/1.1\r\nhost: localhost\r\ncontent-length: 30000000";
    let request = format!("{head}\r\nauthorization: Bearer {viewer}\r\n\r\n{{\"length\":29999980}}\n");
    socket.write_all(request.as_bytes()).await.unwrap();
    socket.write_all(&[7; 64 << 10]).await.unwrap();
    let mut status = [0; 12];
    soon(socket.read_exact(&mut status)).await.unwrap();
    assert_eq!(&status, b"HTTP/1.1 403");
    assert_eq!(put(&host, OPERATOR, 5, vec![7; 4]).await.0, 400, "it was cut short");
    for ttl_s in [0, 10_000_000, u64::MAX] {
        let long = json!({ "length": 1, "ttl_s": ttl_s });
        let (status, answer) = host.post(Some(OPERATOR), "/v1/demo/BlobPut", format!("{long}\nx")).await;
        assert_eq!(status, 200, "it waits as long as a file may: {answer}");
    }
    assert!(!host.reached().contains(&"edit"));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_link_needs_the_right_to_read_a_table_with_the_file() {
    let host = host().await;
    let blob = put(&host, OPERATOR, 3, b"abc".to_vec()).await.1["Blob"].clone();
    assert_eq!(refer(&host, 1, &blob["descriptor"]).await.0, 200);
    let mut access = may(&[]);
    access.grant(Permission::Read, Some("a.tlane:a".into()));
    let limited = host.token(access).await;
    assert_eq!(sign(&host, &limited, &blob["descriptor"], 60).await.0, 404, "as if it did not exist");
    let mut access = may(&[]);
    access.grant(Permission::Read, Some("a.tlane:clips".into()));
    let listener = host.token(access).await;
    assert_eq!(sign(&host, &listener, &blob["descriptor"], 60).await.0, 200);
    let viewer = host.token(may(&[Permission::Read])).await;
    assert_eq!(sign(&host, &viewer, &blob["descriptor"], 60).await.0, 200);
    let mut absent = blob["descriptor"].clone();
    absent[0] = json!(absent[0].as_u64().unwrap() ^ 1);
    assert_eq!(sign(&host, &viewer, &absent, 60).await.0, 404);
    assert_eq!(sign(&host, &viewer, &json!([1, 2]), 60).await.0, 400);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_token_for_one_branch_gets_links_to_the_files_in_it() {
    let host = host().await;
    let blob = put(&host, OPERATOR, 3, b"abc".to_vec()).await.1["Blob"].clone();
    assert_eq!(refer(&host, 1, &blob["descriptor"]).await.0, 200);
    let limited =
        |branch: &str| Access { branches: Some([branch.to_owned()].into()), ..may(&[Permission::Read]) };
    let (own, other) = (host.token(limited("main")).await, host.token(limited("exp/*")).await);
    let (status, answer) = sign(&host, &own, &blob["descriptor"], 60).await;
    assert_eq!(status, 200, "{answer}");
    let ticket = answer["SignedMedia"]["ticket"].as_str().unwrap();
    assert_eq!(get(&host, "demo", ticket, None).await.bytes().await.unwrap(), "abc");
    assert_eq!(sign(&host, &other, &blob["descriptor"], 60).await.0, 404);
}

#[tokio::test(flavor = "multi_thread")]
async fn only_the_site_that_asked_for_a_link_reads_its_file() {
    let host = host().await;
    let blob = put(&host, OPERATOR, 3, b"abc".to_vec()).await.1["Blob"].clone();
    assert_eq!(refer(&host, 1, &blob["descriptor"]).await.0, 200);
    let origins = ["https://good.example".to_owned()].into();
    let token = host.token(Access { origins, ..may(&[Permission::Read]) }).await;
    let ask = json!({ "descriptor": blob["descriptor"], "ttl_s": 60 }).to_string();
    let request = reqwest::Client::new().post(format!("{}/v1/demo/BlobSign", host.address));
    let asked = request.bearer_auth(&token).header("origin", "https://good.example").body(ask).send();
    let theirs = first(asked.await.unwrap()).await.1["SignedMedia"]["ticket"].clone();
    let plain = sign(&host, &token, &blob["descriptor"], 60).await.1["SignedMedia"]["ticket"].clone();
    for (ticket, origin, read) in [
        (&theirs, "https://good.example", true),
        (&theirs, "https://evil.example", false),
        (&theirs, "http://good.example", false),
        (&plain, "https://good.example", false),
        (&plain, "null", false),
    ] {
        let url = format!("{}/v1/demo/File/{}", host.address, ticket.as_str().unwrap());
        let answer = reqwest::Client::new().get(url).header("origin", origin).send().await.unwrap();
        assert_eq!(answer.status(), 200, "an image needs no more");
        let allowed = header(&answer, "access-control-allow-origin");
        assert_eq!(allowed, read.then_some(origin), "{origin}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_upload_over_its_limit_is_refused_before_it_is_stored() {
    let host = host().await;
    let mut access = may(&[Permission::Edit]);
    access.limits.upload_bytes_per_min = Some(1000);
    let token = host.token(access).await;
    let (status, answer) = put(&host, &token, 5000, vec![7; 5000]).await;
    assert_eq!(status, 400, "{answer}");
    // One that does not say its size is counted as it comes.
    let parts = (0..50).map(|_| Ok::<_, std::io::Error>(vec![7; 100]));
    let head = Ok(b"{\"length\":5000}\n".to_vec());
    let body = reqwest::Body::wrap_stream(futures_util::stream::iter([head].into_iter().chain(parts)));
    let request = reqwest::Client::new().post(format!("{}/v1/demo/BlobPut", host.address));
    let (status, answer) = first(request.bearer_auth(&token).body(body).send().await.unwrap()).await;
    assert!(matches!(status, 400 | 429), "{answer}");
    assert!(!host.reached().contains(&"put_blob"));
}
