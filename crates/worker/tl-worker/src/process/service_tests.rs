//! Calls to an actor that a test plays itself, up to what no real one does.
use futures_util::{FutureExt, stream};

use super::*;

const LIMIT: Duration = Duration::from_secs(20);

/// Take the start of a session, as an actor with the generator `twice`.
async fn ready_actor(actor: &mut UnixStream) {
    receive_record(actor, CONTROL).await.unwrap();
    assert_eq!(actor.read_u64().await.unwrap(), 0);
    send_tagged(actor, b'M', br#"{"twice":{"yields":true}}"#).await.unwrap();
    send_tagged(actor, b'J', b"{}").await.unwrap();
}

/// Take the start of a session and its call.
async fn started(actor: &mut UnixStream) {
    ready_actor(actor).await;
    assert_eq!(actor.read_u8().await.unwrap(), b'N');
    receive_record(actor, RECORD).await.unwrap();
}

async fn call(
    socket: &mut UnixStream,
    payload: &[u8],
    values: BoxStream<'static, Result<Vec<u8>>>,
) -> Reply<Response> {
    invoke_twice(socket, payload, Some(values)).await
}

async fn invoke_twice(
    socket: &mut UnixStream,
    payload: &[u8],
    values: Option<BoxStream<'static, Result<Vec<u8>>>>,
) -> Reply<Response> {
    let feed = values.map(|values| {
        let yields = Box::new(|_| ready(Ok(())).boxed());
        Feed { field: "values".into(), values, yields }
    });
    let call = CallSpec::default();
    invoke(socket, Request { call: &call, state: None, method: "twice", payload, feed }, Some(LIMIT)).await
}

fn error(result: Reply<Response>) -> String {
    match result {
        Err(Failure::Actor(error) | Failure::Caller(error)) => error.to_string(),
        Ok(_) => panic!("the call succeeded"),
    }
}

#[tokio::test]
async fn an_answer_ends_a_call_whose_values_never_end() {
    let (mut socket, mut actor) = UnixStream::pair().unwrap();
    let plays = async {
        started(&mut actor).await;
        send_tagged(&mut actor, b'V', b"[0,7]").await.unwrap();
        send_tagged(&mut actor, b'J', b"{}").await.unwrap();
        assert!(actor.read_u8().await.is_err(), "the caller says no more");
        actor.write_u8(b'D').await.unwrap();
        drop(actor);
    };
    let (result, ()) = tokio::join!(call(&mut socket, b"[[], {}]", stream::pending().boxed()), plays);
    assert_eq!(result.map_err(|_| "failed").unwrap().reply, b"7");
}

#[tokio::test]
async fn an_actor_that_stops_reading_still_says_why() {
    let (mut socket, mut actor) = UnixStream::pair().unwrap();
    // More than the socket holds, so the caller is in the middle of it when the actor leaves.
    let large = format!("\"{}\"", "x".repeat(8 << 20)).into_bytes();
    let plays = async {
        started(&mut actor).await;
        assert_eq!(actor.read_u8().await.unwrap(), b'I');
        send_tagged(&mut actor, b'E', br#"[0,"ValueError","enough"]"#).await.unwrap();
        actor.shutdown().await.unwrap();
        drop(actor);
    };
    let values = stream::iter([Ok(large)]).chain(stream::pending()).boxed();
    let (result, ()) = tokio::join!(call(&mut socket, b"[[], {}]", values), plays);
    assert!(error(result).contains("ValueError: enough"));
}

#[tokio::test]
async fn what_is_too_large_is_refused_before_it_is_parsed() {
    // None of this is JSON, so a parser would complain about that.
    let huge = vec![b'x'; RECORD + 1];
    let (mut socket, _actor) = UnixStream::pair().unwrap();
    let refused = error(call(&mut socket, &huge, stream::pending().boxed()).await);
    assert!(refused.contains("arguments of an actor call are larger than 64 MiB"), "{refused}");
    let (mut socket, mut actor) = UnixStream::pair().unwrap();
    let values = stream::iter([Ok(huge)]).boxed();
    let (result, ()) = tokio::join!(call(&mut socket, b"[[], {}]", values), started(&mut actor));
    let refused = error(result);
    assert!(refused.contains("streamed argument is larger than 64 MiB"), "{refused}");
}

#[tokio::test]
async fn what_surrounds_the_arguments_of_a_call_counts_too() {
    // Fits by itself, but not together with the name of the method.
    let text = "x".repeat(RECORD - br#"[[""],{}]"#.len());
    let payload = format!(r#"[["{text}"],{{}}]"#).into_bytes();
    assert_eq!(payload.len(), RECORD);
    for streams in [false, true] {
        let (mut socket, mut actor) = UnixStream::pair().unwrap();
        let values = streams.then(|| stream::pending().boxed());
        let (result, ()) = tokio::join!(invoke_twice(&mut socket, &payload, values), ready_actor(&mut actor));
        let refused = error(result);
        assert!(refused.contains("arguments of an actor call are larger than 64 MiB"), "{refused}");
        drop(socket);
        assert!(actor.read_u8().await.is_err(), "nothing of the call was sent");
    }
}

#[tokio::test]
async fn both_brackets_around_collected_values_count() {
    for (over, fits) in [(0, true), (1, false)] {
        let (mut socket, mut actor) = UnixStream::pair().unwrap();
        // Two values with a comma between them and brackets around them.
        let half = RECORD / 2;
        let value = |len: usize| format!(r#"[0,"{}"]"#, "x".repeat(len - 2)).into_bytes();
        let plays = async {
            ready_actor(&mut actor).await;
            assert_eq!(actor.read_u8().await.unwrap(), b'C');
            receive_record(&mut actor, RECORD).await.unwrap();
            send_tagged(&mut actor, b'Y', &value(half)).await.unwrap();
            send_tagged(&mut actor, b'Y', &value(half - 3 + over)).await.unwrap();
            if fits {
                send_tagged(&mut actor, b'V', b"[0,null]").await.unwrap();
                send_tagged(&mut actor, b'J', b"{}").await.unwrap();
                assert!(actor.read_u8().await.is_err(), "the caller says no more");
                actor.write_u8(b'D').await.unwrap();
                drop(actor);
            }
        };
        let (result, ()) = tokio::join!(invoke_twice(&mut socket, b"[[], {}]", None), plays);
        if fits {
            assert_eq!(result.map_err(|_| "failed").unwrap().reply.len(), RECORD);
        } else {
            assert!(error(result).contains("yielded more than 64 MiB"));
        }
    }
}
