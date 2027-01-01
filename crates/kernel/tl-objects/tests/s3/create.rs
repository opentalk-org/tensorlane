//! Large objects that are only created.
use bytes::Bytes;
use futures_util::{StreamExt, stream};
use tl_core::{Error, runtime};
use tl_objects::{ByteStream, Objects, Payload, Provider, S3Objects};

use super::support::{Fault, Server};
use super::{PART, chunks, multipart};

async fn stores(provider: Provider) -> (Server, S3Objects) {
    let server = Server::start().await;
    server.bucket.lock().unwrap().gcs = provider == Provider::Gcs;
    let mut config = multipart(&server);
    config.provider = provider;
    let store = S3Objects::new(config).unwrap();
    (server, store)
}

fn filled(byte: u8) -> Bytes {
    vec![byte; PART + 1001].into()
}

fn streamed(data: &Bytes) -> Payload {
    Payload::Stream { len: data.len() as u64, stream: chunks(data, 300_007) }
}

#[tokio::test(flavor = "multi_thread")]
async fn competing_large_objects_have_one_winner() {
    for provider in [Provider::S3, Provider::Gcs] {
        let (server, store) = stores(provider).await;
        let create = |byte: u8| {
            let (store, data) = (store.clone(), filled(byte));
            async move { store.put_payload_if_absent("big", streamed(&data)).await.unwrap() }
        };
        let writers: Vec<_> = (1..=6).map(|byte| (byte, tokio::spawn(create(byte)))).collect();
        let mut winners = Vec::new();
        for (byte, writer) in writers {
            winners.extend(writer.await.unwrap().map(|token| (byte, token)));
        }
        let [(winner, token)] = &winners[..] else { panic!("{winners:?}") };
        // Nor does a later one replace it, whatever it holds.
        assert_eq!((create(9).await, create(*winner).await), (None, None));
        assert_eq!(server.object("big").unwrap(), filled(*winner));
        assert_eq!(store.head("big").await.unwrap().unwrap().token, *token);
        assert!(server.bucket.lock().unwrap().uploads.is_empty(), "refused uploads are aborted");

        // The request that shows the object has the condition.
        let (seen, gcs) = (server.seen(), provider == Provider::Gcs);
        let (method, name) =
            if gcs { ("PUT", "x-goog-if-generation-match") } else { ("POST", "if-none-match") };
        let conditions = seen.iter().filter(|r| r.method == method && r.headers.contains_key(name)).count();
        assert_eq!(conditions, 8);
        assert!(
            !gcs || seen.iter().all(|r| r.query.is_empty()),
            "GCS takes no condition on an upload in parts"
        );

        let small = Payload::Bytes("small".into());
        assert!(store.put_payload_if_absent("small", small).await.unwrap().is_some());
        assert!(
            store.put_payload_if_absent("small", Payload::Bytes("other".into())).await.unwrap().is_none()
        );
    }
}

#[tokio::test]
async fn a_lost_reply_never_claims_a_large_object() {
    let (server, store) = stores(Provider::S3).await;
    // The first request starts the upload, and the reply to the one that completes it is lost.
    let data = filled(1);
    let faulty = server.clone();
    let parts = chunks(&data, PART).chain(stream::once(async move {
        faulty.fault(Fault::LostReply("POST"));
        Ok(Bytes::new())
    }));
    let payload = Payload::Stream { len: data.len() as u64, stream: Box::pin(parts) };
    assert_eq!(store.put_payload_if_absent("a", payload).await.unwrap(), None);
    assert_eq!(server.object("a").unwrap(), data);

    // A stream that went out once cannot be sent again.
    let (server, store) = stores(Provider::Gcs).await;
    server.fault(Fault::Status("PUT", 503));
    assert!(store.put_payload_if_absent("a", streamed(&data)).await.is_err());
    assert_eq!((server.seen().len(), server.object("a")), (1, None));
}

#[tokio::test]
async fn a_broken_stream_creates_nothing_and_says_why() {
    for provider in [Provider::S3, Provider::Gcs] {
        let (server, store) = stores(provider).await;
        let (data, denied) = (filled(1), Error::PermissionDenied("revoked".into()));
        let len = data.len() as u64;
        let last = denied.clone();
        let broken: ByteStream = Box::pin(chunks(&data, PART).chain(stream::iter([Err(last)])));
        let payload = Payload::Stream { len: len + 1, stream: broken };
        assert_eq!(store.put_payload_if_absent("a", payload).await, Err(denied));
        for (len, error) in [(len + 1, "stream ended early"), (len - 1, "stream is longer than declared")] {
            let payload = Payload::Stream { len, stream: chunks(&data, PART) };
            assert_eq!(store.put_payload_if_absent("a", payload).await, Err(runtime(error)));
        }
        assert_eq!(server.object("a"), None);
        assert!(server.bucket.lock().unwrap().uploads.is_empty());
    }
}
