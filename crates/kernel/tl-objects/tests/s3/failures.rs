//! Lost replies, provider errors and malformed listings.
use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt, stream};
use tl_core::Error;
use tl_objects::{ByteStream, Objects, Payload, Provider, S3Objects};
use tl_types::CasToken;

use super::support::{Fault, Server, error};
use super::{PART, chunks, multipart, pattern};

const MINE: Bytes = Bytes::from_static(b"same");

#[tokio::test]
async fn a_retried_write_never_claims_equal_content() {
    let server = Server::start().await;
    let store = server.store();
    // The first attempt wins, its reply is lost and the second attempt conflicts with it.
    server.fault(Fault::LostReply("PUT"));
    assert_eq!(store.put_if_absent("refs/a", MINE).await.unwrap(), None);
    assert_eq!(server.object("refs/a").unwrap(), MINE);
    // Someone else holds equal content and this writer only retried.
    server.fault(Fault::Status("PUT", 503));
    assert_eq!(store.put_if_absent("refs/a", MINE).await.unwrap(), None);
    // A stale token stays stale although the current content is what the write wanted.
    let stale = CasToken { etag: "\"stale\"".into(), provider_gen: None };
    server.fault(Fault::Status("PUT", 503));
    assert_eq!(store.put_if_match("refs/a", &stale, MINE).await.unwrap(), None);
}

#[tokio::test(flavor = "multi_thread")]
async fn competing_equal_writes_have_at_most_one_winner() {
    for lost in [0, 1, 3] {
        for round in 0..10 {
            let server = Server::start().await;
            (0..lost).for_each(|_| server.fault(Fault::LostReply("PUT")));
            let writers = (0..8).map(|_| {
                let store = server.store();
                tokio::spawn(async move { store.put_if_absent("refs/a", MINE).await.unwrap() })
            });
            let mut winners = 0;
            for writer in writers.collect::<Vec<_>>() {
                winners += usize::from(writer.await.unwrap().is_some());
            }
            assert!(winners <= 1, "{lost} lost, round {round}: {winners} winners");
            assert!(lost > 0 || winners == 1);
        }
    }
}

#[tokio::test]
async fn tokens_of_another_provider_match_nothing() {
    let etag = "\"0123\"".to_owned();
    let s3 = CasToken { etag: etag.clone(), provider_gen: None };
    let gcs = |generation: &str| CasToken { etag: etag.clone(), provider_gen: Some(generation.into()) };
    let wildcard = CasToken { etag: "*".into(), provider_gen: None };
    for (provider, tokens) in [
        (Provider::S3, vec![CasToken::default(), gcs("7"), wildcard]),
        (Provider::Gcs, vec![s3, gcs("0"), gcs(""), gcs("x")]),
    ] {
        let server = Server::start().await;
        server.bucket.lock().unwrap().gcs = provider == Provider::Gcs;
        let mut config = server.config();
        config.provider = provider;
        let store = S3Objects::new(config).unwrap();
        store.put("a", Payload::Bytes(MINE)).await.unwrap();
        server.seen();
        for token in &tokens {
            for key in ["a", "absent"] {
                assert_eq!(store.put_if_match(key, token, MINE).await.unwrap(), None);
            }
            assert_eq!(
                store.get_ranges("a", std::slice::from_ref(&(0..1)), Some(token)).await,
                Err(Error::PlanStale)
            );
            assert_eq!(store.get_ranges("a", &[], Some(token)).await, Err(Error::PlanStale));
            assert_eq!(store.get_stream("a", None, Some(token)).await.err(), Some(Error::PlanStale));
        }
        assert!(store.put_if_match("../a", &tokens[0], MINE).await.is_err());
        assert_eq!(server.seen().len(), 0);
    }
}

#[tokio::test]
async fn gcs_replies_must_name_the_generation() {
    let server = Server::start().await;
    let mut config = server.config();
    config.provider = Provider::Gcs;
    let store = S3Objects::new(config).unwrap();
    assert!(store.put("a", Payload::Bytes(MINE)).await.is_err());
    assert!(store.head("a").await.is_err() && store.get("a").await.is_err());
}

/// Queues `faults` once everything before the end of the stream was sent.
fn then_fault(server: &Server, data: &Bytes, faults: Vec<Fault>) -> ByteStream {
    let server = server.clone();
    Box::pin(chunks(data, PART).chain(stream::once(async move {
        faults.into_iter().for_each(|fault| server.fault(fault));
        Ok(Bytes::new())
    })))
}

#[tokio::test]
async fn a_lost_completion_is_accepted_only_for_the_uploaded_parts() {
    let server = Server::start().await;
    let store = S3Objects::new(multipart(&server)).unwrap();
    let data = pattern(PART + 1001);
    let len = data.len() as u64;
    let lost = vec![Fault::Body("POST", error("InternalError")), Fault::LostReply("POST")];
    let token =
        store.put("a", Payload::Stream { len, stream: then_fault(&server, &data, lost) }).await.unwrap();
    assert_eq!(server.object("a").unwrap(), data);
    assert_eq!(store.head("a").await.unwrap().unwrap().token, token);

    // The upload is gone, and an object of the same length is somebody else's.
    let other = Bytes::from(vec![9; data.len()]);
    server.bucket.lock().unwrap().objects.insert("team/proj/b".into(), (other.clone(), 1));
    let gone = vec![Fault::Status("POST", 503), Fault::Status("POST", 404)];
    let failed = store.put("b", Payload::Stream { len, stream: then_fault(&server, &data, gone) }).await;
    assert!(matches!(failed, Err(Error::NotFound(_))));
    assert_eq!(server.object("b").unwrap(), other);
    assert!(server.bucket.lock().unwrap().uploads.is_empty());
}

#[tokio::test]
async fn a_refused_range_is_never_data() {
    let server = Server::start().await;
    let store = server.store();
    store.put("empty", Payload::Bytes(Bytes::new())).await.unwrap();
    store.put("full", Payload::Bytes(MINE)).await.unwrap();
    server.seen();
    // Without `Content-Range`, as S3 replies.
    server.fault(Fault::Status("GET", 416));
    assert!(store.get_stream("empty", None, None).await.unwrap().next().await.is_none());
    assert_eq!(server.seen().iter().map(|r| r.method.as_str()).collect::<Vec<_>>(), ["GET", "HEAD"]);
    server.fault(Fault::Status("GET", 416));
    assert!(store.get_stream("full", None, None).await.is_err());
    server.fault(Fault::Status("GET", 416));
    assert!(store.get_stream("full", Some(0..2), None).await.is_err());
    assert!(store.get_stream("empty", Some(0..1), None).await.is_err());
    // The end of the address space is only past the end.
    assert!(store.get_stream("full", Some(u64::MAX - 1..u64::MAX), None).await.is_err());
    let reversed = std::ops::Range { start: 2, end: 1 };
    assert!(matches!(store.get_stream("full", Some(reversed), None).await, Err(Error::Definition(_))));
    let none: Vec<Bytes> =
        store.get_stream("full", Some(9..9), None).await.unwrap().try_collect().await.unwrap();
    assert!(none.is_empty());
}

#[tokio::test]
async fn failed_deletes_are_repeated_only_for_passing_reasons() {
    let server = Server::start().await;
    let store = server.store();
    let keys = ["a", "b", "c"].map(String::from);
    let fill = async |failures: u32, code: &'static str| {
        for key in &keys {
            store.put(key, Payload::Bytes(MINE)).await.unwrap();
        }
        server.bucket.lock().unwrap().undeletable.insert("team/proj/b".into(), (failures, code));
        server.seen();
    };
    for code in ["InternalError", "SlowDown", "ServiceUnavailable"] {
        fill(2, code).await;
        assert_eq!(store.delete_batch(&keys).await.unwrap(), 3);
        assert!(keys.iter().all(|key| server.object(key).is_none()));
        let counts = server
            .seen()
            .iter()
            .map(|r| String::from_utf8_lossy(&r.body).matches("<Key>").count())
            .collect::<Vec<_>>();
        assert_eq!(counts, [3, 1, 1]);
    }
    fill(u32::MAX, "AccessDenied").await;
    let denied = store.delete_batch(&keys).await;
    assert_eq!(denied, Err(Error::PermissionDenied("delete b: AccessDenied".into())));
    assert_eq!(server.seen().len(), 1);
    assert_eq!(keys.each_ref().map(|key| server.object(key).is_some()), [false, true, false]);
    fill(u32::MAX, "SlowDown").await;
    assert!(matches!(store.delete_batch(&keys).await, Err(Error::RateLimited(_))));
    assert_eq!(server.seen().len(), 8);
    assert_eq!(server.object("b").unwrap(), MINE);
}

fn listing(keys: &[&str], next: Option<&str>) -> Fault {
    let item = |key: &&str| {
        format!(
            "<Contents><Key>{key}</Key><LastModified>2009-02-13T23:31:30Z</LastModified><Size>1</Size></Contents>"
        )
    };
    let items: String = keys.iter().map(item).collect();
    let next =
        next.map_or(String::new(), |next| format!("<NextContinuationToken>{next}</NextContinuationToken>"));
    let body = format!("<ListBucketResult><IsTruncated>true</IsTruncated>{next}{items}</ListBucketResult>");
    Fault::Body("GET", body.into())
}

#[tokio::test]
async fn listings_must_continue_and_stay_below_the_prefix() {
    let server = Server::start().await;
    let store = server.store();
    server.fault(listing(&["team/proj/p/a"], None));
    assert!(store.list("p/", None, 9).await.is_err());
    server.fault(listing(&["team/proj/p/a"], Some("t")));
    server.fault(listing(&["team/proj/p/b"], Some("t")));
    assert!(store.list("p/", None, 9).await.is_err());
    // The loop ends at the limit, whatever the provider claims to have left.
    server.fault(listing(&["p/x", "team/proj/q/x", "team/proj/p/a", "team/proj/p/b"], Some("t")));
    let page = store.list("p/", None, 1).await.unwrap();
    assert_eq!(page.iter().map(|entry| entry.key.as_str()).collect::<Vec<_>>(), ["p/a"]);
    server.seen();
    assert_eq!(store.list("p/", None, 0).await.unwrap(), []);
    assert!(store.list("../", None, 0).await.is_err());
    assert!(server.seen().is_empty());
}

#[tokio::test]
async fn rejects_configurations_no_provider_accepts() {
    let server = Server::start().await;
    let part = PART as u64;
    for (bucket, region, part_size, threshold) in [
        ("", "auto", part, 1),
        ("bkt", "", part, 1),
        ("bkt", "auto", part - 1, 1),
        ("bkt", "auto", (5 << 30) + 1, 1),
        ("bkt", "auto", part, u64::MAX),
    ] {
        let mut config = server.config();
        (config.bucket, config.region) = (bucket.into(), region.into());
        (config.part_size, config.multipart_threshold) = (part_size, threshold);
        assert!(matches!(S3Objects::new(config), Err(Error::Definition(_))));
    }
}
