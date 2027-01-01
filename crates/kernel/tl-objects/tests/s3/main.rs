//! `S3Objects` against a loopback HTTP server that checks every signature.
// A list holding one byte range is what these calls take.
#![allow(clippy::single_range_in_vec_init)]

mod create;
mod failures;
mod support;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, SystemTime};

use base64::Engine;
use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt, stream};
use md5::{Digest, Md5};
use support::{Fault, Server};
use tl_core::{Error, runtime};
use tl_objects::{
    ByteStream, Credentials, Objects, Payload, ProvideCredentials, Provider, S3Objects, S3ObjectsConfig,
    SharedCredentialsProvider,
};
use tl_types::CasToken;

const MIB: usize = 1 << 20;
/// Smallest part that providers accept.
const PART: usize = 5 * MIB;

/// Uploads everything over 100 bytes in parts of `PART`.
fn multipart(server: &Server) -> S3ObjectsConfig {
    let mut config = server.config();
    (config.multipart_threshold, config.part_size) = (100, PART as u64);
    config
}

fn pattern(len: usize) -> Bytes {
    (0..len).map(|i| (i % 253) as u8).collect::<Vec<_>>().into()
}

fn chunks(data: &Bytes, size: usize) -> ByteStream {
    let parts: Vec<_> = data.chunks(size).map(|c| Ok(Bytes::copy_from_slice(c))).collect();
    Box::pin(stream::iter(parts))
}

#[tokio::test]
async fn puts_unsigned_payloads_and_reads_them_back() {
    let server = Server::start().await;
    let store = server.store();
    // Reserved characters exercise the canonical path encoding.
    let key = "packs/a b+ż&=?#%/~x.pk";
    let token = store.put(key, Payload::Bytes(Bytes::from_static(b"payload"))).await.unwrap();
    let put = &server.seen()[0];
    assert_eq!(put.headers["x-amz-content-sha256"], "UNSIGNED-PAYLOAD");
    assert_eq!(put.path, format!("/bkt/team/proj/{key}"));
    let meta = store.head(key).await.unwrap().unwrap();
    assert_eq!((meta.len, &meta.token), (7, &token));
    assert_eq!(store.get(key).await.unwrap(), Some((Bytes::from_static(b"payload"), token)));
    assert_eq!(server.seen().len(), 2);
    assert_eq!(store.head("missing").await.unwrap(), None);
    assert_eq!(store.get("missing").await.unwrap(), None);
    assert!(matches!(store.get_ranges("missing", &[0..1], None).await, Err(Error::NotFound(_))));
    assert!(store.put("../escape", Payload::Bytes(Bytes::new())).await.is_err());
}

#[tokio::test]
async fn coalesces_ranges_and_pins_the_version() {
    let server = Server::start().await;
    let store = server.store();
    let data = pattern(20 * MIB);
    let token = store.put("a", Payload::Bytes(data.clone())).await.unwrap();
    server.seen();
    let m = MIB as u64;
    let ranges = [19 * m..19 * m + 5, 10..20, 20 + m..30 + m, 7..7, 3 * m..4 * m];
    let parts = store.get_ranges("a", &ranges, Some(&token)).await.unwrap();
    for (range, part) in ranges.iter().zip(&parts) {
        assert_eq!(part, &data[range.start as usize..range.end as usize]);
    }
    let seen = server.seen();
    let mut reads: Vec<_> = seen.iter().map(|r| r.headers["range"].clone()).collect();
    reads.sort();
    let mut expected = [
        format!("bytes=10-{}", 29 + m),
        format!("bytes={}-{}", 3 * m, 4 * m - 1),
        format!("bytes={}-{}", 19 * m, 19 * m + 4),
    ];
    expected.sort();
    assert_eq!(reads, expected);
    assert!(seen.iter().all(|r| r.headers["if-match"] == token.etag));
    assert!(store.get_ranges("a", &[20 * m - 1..20 * m + 1], None).await.is_err());

    store.put("a", Payload::Bytes(Bytes::from_static(b"new"))).await.unwrap();
    assert_eq!(store.get_ranges("a", &[0..1], Some(&token)).await, Err(Error::PlanStale));
    assert_eq!(store.get_ranges("a", &[1..1], Some(&token)).await, Err(Error::PlanStale));
}

#[tokio::test]
async fn streams_from_one_version_and_survives_a_broken_connection() {
    let server = Server::start().await;
    let store = server.store();
    let data = pattern(33 * MIB + 7);
    let mut config = server.config();
    config.multipart_threshold = 64 << 20;
    let single = S3Objects::new(config).unwrap();
    single.put("a", Payload::Bytes(data.clone())).await.unwrap();
    server.seen();
    let mut read = store.get_stream("a", None, None).await.unwrap();
    let first = read.next().await.unwrap().unwrap();
    server.fault(Fault::LostReply("GET"));
    let rest: Vec<Bytes> = read.try_collect().await.unwrap();
    assert_eq!([vec![first], rest].concat().concat(), data);
    let seen = server.seen();
    assert_eq!(seen.len(), 6);
    assert!(seen[1..].iter().all(|r| r.headers.contains_key("if-match")));

    let part: Vec<Bytes> =
        store.get_stream("a", Some(5..12), None).await.unwrap().try_collect().await.unwrap();
    assert_eq!(part.concat(), data[5..12]);
    assert!(store.get_stream("a", Some(5..data.len() as u64 + 1), None).await.is_err());
    assert!(store.get_stream("a", Some(1 << 40..1 << 41), None).await.is_err());

    let mut read = store.get_stream("a", None, None).await.unwrap();
    single.put("a", Payload::Bytes(Bytes::from_static(b"new"))).await.unwrap();
    read.next().await.unwrap().unwrap();
    assert_eq!(read.next().await.unwrap(), Err(Error::PlanStale));

    store.put("empty", Payload::Bytes(Bytes::new())).await.unwrap();
    assert!(store.get_stream("empty", None, None).await.unwrap().next().await.is_none());
}

#[tokio::test]
async fn conditional_writes_have_one_winner() {
    for gcs in [false, true] {
        let server = Server::start().await;
        server.bucket.lock().unwrap().gcs = gcs;
        let mut config = server.config();
        config.provider = if gcs { Provider::Gcs } else { Provider::S3 };
        let store = S3Objects::new(config).unwrap();
        let body = |text: &'static str| Bytes::from_static(text.as_bytes());
        let first = store.put_if_absent("refs/a", body("1")).await.unwrap().unwrap();
        assert_eq!(first.provider_gen.is_some(), gcs);
        assert_eq!(store.put_if_absent("refs/a", body("x")).await.unwrap(), None);
        let second = store.put_if_match("refs/a", &first, body("2")).await.unwrap().unwrap();
        assert_eq!(store.put_if_match("refs/a", &first, body("3")).await.unwrap(), None);
        assert_eq!(server.object("refs/a").unwrap(), "2");
        assert_eq!(store.get_ranges("refs/a", &[0..1], Some(&first)).await, Err(Error::PlanStale));
        assert_eq!(store.put_if_match("refs/gone", &second, body("4")).await.unwrap(), None);
        server.fault(Fault::Status("PUT", 409));
        assert_eq!(store.put_if_match("refs/a", &second, body("5")).await.unwrap(), None);
        let (name, value) = if gcs { ("x-goog-if-generation-match", "0") } else { ("if-none-match", "*") };
        let seen = server.seen();
        assert_eq!(seen[0].headers[name], value);
        let used = if gcs { "x-goog-if-generation-match" } else { "if-match" };
        assert_eq!(seen[2].headers[used], first.provider_gen.unwrap_or(first.etag));
    }
}

#[tokio::test]
async fn multipart_uploads_stream_in_equal_parts() {
    for provider in [Provider::S3, Provider::Gcs] {
        let server = Server::start().await;
        server.bucket.lock().unwrap().gcs = provider == Provider::Gcs;
        let mut config = multipart(&server);
        config.provider = provider;
        let store = S3Objects::new(config).unwrap();
        let data = pattern(4 * PART + 1001);
        let len = data.len() as u64;
        for payload in [
            Payload::Bytes(data.clone()),
            Payload::Stream { len, stream: chunks(&data, 300_007) },
            Payload::Stream { len, stream: chunks(&data, PART + 9) },
        ] {
            server.seen();
            let token = store.put("big", payload).await.unwrap();
            assert_eq!(server.object("big").unwrap(), data);
            assert_eq!(token.provider_gen.is_some(), provider == Provider::Gcs);
            assert_eq!(store.head("big").await.unwrap().unwrap().token, token);
            let seen = server.seen();
            let mut parts: Vec<_> = seen.iter().filter(|r| r.method == "PUT").collect();
            assert!(parts.iter().all(|r| r.headers["x-amz-content-sha256"] == "UNSIGNED-PAYLOAD"));
            parts.sort_by_key(|r| r.query["partNumber"].clone());
            assert_eq!(
                parts.iter().map(|r| r.body.len()).collect::<Vec<_>>(),
                [PART, PART, PART, PART, 1001]
            );
        }
        server.seen();
        let small = Payload::Stream { len: 100, stream: chunks(&data.slice(..100), 9) };
        store.put("small", small).await.unwrap();
        assert_eq!(server.seen().len(), 1);
    }
}

#[tokio::test]
async fn failed_and_cancelled_uploads_are_aborted() {
    let server = Server::start().await;
    let store = S3Objects::new(multipart(&server)).unwrap();
    let data = pattern(2 * PART + 7);
    let len = data.len() as u64;
    let failing = Box::pin(chunks(&data, PART).chain(stream::iter([Err(runtime("source failed"))])));
    for (len, stream) in
        [(len + 9, failing as ByteStream), (len + 9, chunks(&data, PART)), (len - 9, chunks(&data, PART))]
    {
        assert!(store.put("bad", Payload::Stream { len, stream }).await.is_err());
        let bucket = server.bucket.lock().unwrap();
        assert!(bucket.uploads.is_empty());
        assert_eq!(bucket.seen.last().unwrap().method, "DELETE");
    }
    server.fault(Fault::Status("PUT", 400));
    assert!(store.put("bad", Payload::Bytes(data.clone())).await.is_err());
    assert!(server.bucket.lock().unwrap().uploads.is_empty());

    // Cancel once a part has arrived.
    let stalled = Box::pin(chunks(&data, PART).chain(stream::pending()));
    let task =
        tokio::spawn(
            async move { store.put("bad", Payload::Stream { len: len + 9, stream: stalled }).await },
        );
    let until = async |done: &dyn Fn(&support::Bucket) -> bool| {
        while !done(&server.bucket.lock().unwrap()) {
            tokio::task::yield_now().await;
        }
    };
    let deadline = Duration::from_secs(10);
    tokio::time::timeout(deadline, until(&|b| b.uploads.values().any(|p| !p.is_empty()))).await.unwrap();
    task.abort();
    tokio::time::timeout(deadline, until(&|b| b.uploads.is_empty())).await.unwrap();
    assert_eq!(server.object("bad"), None);
}

#[tokio::test]
async fn deletes_in_thousand_key_chunks_with_md5() {
    let server = Server::start().await;
    let store = server.store();
    store.put("packs/x&<y>.pk", Payload::Bytes(Bytes::new())).await.unwrap();
    server.seen();
    let mut keys: Vec<String> = (0..2300).map(|i| format!("packs/{i}")).collect();
    keys.push("packs/x&<y>.pk".into());
    assert_eq!(store.delete_batch(&keys).await.unwrap(), 2301);
    assert_eq!(server.object("packs/x&<y>.pk"), None);
    let seen = server.seen();
    let mut sizes: Vec<_> =
        seen.iter().map(|r| String::from_utf8_lossy(&r.body).matches("<Key>").count()).collect();
    sizes.sort_unstable();
    assert_eq!(sizes, [301, 1000, 1000]);
    for request in &seen {
        let md5 = base64::engine::general_purpose::STANDARD.encode(Md5::digest(&request.body));
        assert_eq!(request.headers["content-md5"], md5);
    }
    assert_eq!(store.delete_batch(&[]).await.unwrap(), 0);
}

#[tokio::test]
async fn lists_pages_in_key_order() {
    let server = Server::start().await;
    let store = server.store();
    {
        let mut bucket = server.bucket.lock().unwrap();
        for i in 0..2500 {
            bucket.objects.insert(format!("team/proj/p/{i:04}&"), (Bytes::from_static(b"abc"), 1));
        }
        bucket.objects.insert("team/proj/p/".into(), (Bytes::new(), 1));
        bucket.objects.insert("team/project2/p/x".into(), (Bytes::new(), 1));
    }
    let all = store.list("p/", None, usize::MAX).await.unwrap();
    assert_eq!(all.len(), 2500);
    assert_eq!((all[0].key.as_str(), all[0].len, all[0].modified_ms), ("p/0000&", 3, 1_234_567_890_123));
    assert_eq!(server.seen().len(), 3);
    let page = store.list("p/", Some("p/0009&"), 5).await.unwrap();
    assert_eq!(
        page.iter().map(|e| e.key.as_str()).collect::<Vec<_>>(),
        ["p/0010&", "p/0011&", "p/0012&", "p/0013&", "p/0014&"]
    );
    assert_eq!(store.list("", None, usize::MAX).await.unwrap().len(), 2500);
    assert_eq!(store.list("q", None, 5).await.unwrap(), []);
}

#[tokio::test]
async fn retries_transient_failures_and_reads_the_server_clock() {
    let server = Server::start().await;
    let store = server.store();
    for status in [408, 429, 500, 503] {
        server.fault(Fault::Status("PUT", status));
    }
    store.put("a", Payload::Bytes(Bytes::from_static(b"x"))).await.unwrap();
    assert_eq!(server.seen().len(), 5);
    for (status, attempts) in [(403, 1), (400, 1), (429, 8)] {
        for _ in 0..attempts {
            server.fault(Fault::Status("GET", status));
        }
        let error = store.get("a").await.unwrap_err();
        assert_eq!(server.seen().len(), attempts);
        assert_eq!(matches!(error, Error::PermissionDenied(_)), status == 403);
        assert_eq!(matches!(error, Error::RateLimited(_)), status == 429);
    }
    assert_eq!(store.server_time_ms().await.unwrap(), 1_234_567_890_000);
}

#[derive(Debug)]
struct Rotating(Arc<AtomicUsize>, Duration);

impl ProvideCredentials for Rotating {
    fn provide_credentials<'a>(&'a self) -> aws_credential_types::provider::future::ProvideCredentials<'a>
    where
        Self: 'a,
    {
        self.0.fetch_add(1, Ordering::Relaxed);
        let expiry = Some(SystemTime::now() + self.1);
        let keys = Credentials::new("AKID", "secret", Some("session".into()), expiry, "test");
        aws_credential_types::provider::future::ProvideCredentials::ready(Ok(keys))
    }
}

#[tokio::test]
async fn refreshes_credentials_only_when_needed() {
    let server = Server::start().await;
    for (lifetime, calls) in [(3600, 1), (30, 3)] {
        let count = Arc::new(AtomicUsize::new(0));
        let mut config = server.config();
        config.credentials =
            SharedCredentialsProvider::new(Rotating(count.clone(), Duration::from_secs(lifetime)));
        let store = S3Objects::new(config).unwrap();
        for _ in 0..3 {
            store.head("a").await.unwrap();
        }
        assert_eq!(count.load(Ordering::Relaxed), calls);
        server.fault(Fault::Status("HEAD", 403));
        store.head("a").await.unwrap_err();
        store.head("a").await.unwrap();
        assert_eq!(count.load(Ordering::Relaxed), calls + if calls == 1 { 1 } else { 2 });
    }
    let token = CasToken::default();
    assert_eq!(server.store().put_if_match("none", &token, Bytes::new()).await.unwrap(), None);
}
