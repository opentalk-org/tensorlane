//! What `HttpObjects` takes from a server that answers wrongly.
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::time::Duration;

use bytes::Bytes;
use futures_util::StreamExt;
use tl_core::Error;
use tl_objects::{HttpObjects, Objects, Payload};

const KEY: &str = "packs/main/a.pk";
const CHUNKED: &str = "transfer-encoding: chunked";

/// Answer one request.
fn serve(stream: &mut TcpStream, answer: &str) -> std::io::Result<()> {
    let mut asked = Vec::new();
    while !asked.ends_with(b"\r\n\r\n") {
        let mut byte = [0];
        stream.read_exact(&mut byte)?;
        asked.push(byte[0]);
    }
    stream.write_all(answer.as_bytes())
}

/// A store behind a server that gives this answer to every request, and never ends the connection: whoever waits
/// for more than the answer has waits forever.
fn store(status: &str, headers: &[&str], body: &str) -> HttpObjects {
    let answer = format!("HTTP/1.1 {status}\r\n{}\r\n\r\n{body}", headers.join("\r\n"));
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let (mut stream, answer) = (stream.unwrap(), answer.clone());
            std::thread::spawn(move || while serve(&mut stream, &answer).is_ok() {});
        }
    });
    HttpObjects::new(&format!("http://{address}"), "p", "token", None).unwrap()
}

async fn soon<T>(work: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(10), work).await.expect("no answer needs so long")
}

/// What a stream gives before it ends, and its error.
async fn streamed(store: &HttpObjects, range: Option<std::ops::Range<u64>>) -> (String, Option<String>) {
    let mut parts = match soon(store.get_stream(KEY, range, None)).await {
        Ok(parts) => parts,
        Err(error) => return (String::new(), Some(error.to_string())),
    };
    let mut text = String::new();
    while let Some(part) = soon(parts.next()).await {
        match part {
            Ok(part) => text.push_str(std::str::from_utf8(&part).unwrap()),
            Err(error) => {
                assert!(soon(parts.next()).await.is_none(), "nothing follows an error");
                return (text, Some(error.to_string()));
            }
        }
    }
    (text, None)
}

/// The errors of both ways to read a range, neither of which gives any content.
#[track_caller]
fn refused(both: [Option<String>; 2], why: &str) {
    for error in both {
        assert!(error.as_ref().is_some_and(|error| error.contains(why)), "{error:?}");
    }
}

async fn both(store: &HttpObjects) -> [Option<String>; 2] {
    let ranges = std::slice::from_ref(&(2..7));
    let whole = soon(store.get_ranges(KEY, ranges, None)).await.err().map(|error| error.to_string());
    let (text, error) = streamed(store, Some(2..7)).await;
    assert_eq!(text, "");
    [whole, error]
}

#[tokio::test]
async fn a_right_answer_is_read() {
    let part = store("206 Partial Content", &["content-range: bytes 2-6/9", "content-length: 5"], "hello");
    let read = soon(part.get_ranges(KEY, &[2..4, 4..7], None)).await.unwrap();
    assert_eq!(read, [Bytes::from("he"), Bytes::from("llo")]);
    assert_eq!(streamed(&part, Some(2..7)).await, ("hello".into(), None));
    for (headers, body) in [("content-length: 5", "hello"), (CHUNKED, "2\r\nhe\r\n3\r\nllo\r\n0\r\n\r\n")] {
        let whole = store("200 OK", &[headers], body);
        assert_eq!(soon(whole.get(KEY)).await.unwrap().unwrap().0, "hello");
        assert_eq!(streamed(&whole, None).await, ("hello".into(), None));
    }
    let missing = store("404 Not Found", &["content-length: 0"], "");
    assert!(soon(missing.get(KEY)).await.unwrap().is_none());
    assert!(matches!(soon(missing.get_stream(KEY, None, None)).await, Err(Error::NotFound(_))));
}

#[tokio::test]
async fn a_wrong_status_is_refused_before_its_body() {
    // These bodies never come.
    let ignored = store("200 OK", &["content-length: 5"], "");
    refused(both(&ignored).await, "the server answered 200");
    let part = store("206 Partial Content", &["content-range: bytes 0-4/9", "content-length: 5"], "");
    assert!(soon(part.get(KEY)).await.unwrap_err().to_string().contains("the server answered 206"));
    assert!(streamed(&part, None).await.1.unwrap().contains("the server answered 206"));
    assert!(soon(part.head(KEY)).await.unwrap_err().to_string().contains("the server answered 206"));
    let past = store("416 Range Not Satisfiable", &["content-range: bytes */2", "content-length: 5"], "");
    refused(both(&past).await, "past the end");
}

#[tokio::test]
async fn another_byte_range_is_refused() {
    for wrong in ["bytes 1-5/9", "bytes 2-7/9", "bytes 2-5/9", "bytes 2-6/6", "bytes 2-6", "items 2-6/9", "x"]
    {
        let header = format!("content-range: {wrong}");
        refused(both(&store("206 Partial Content", &[&header, CHUNKED], "")).await, "another byte range");
    }
    refused(both(&store("206 Partial Content", &[CHUNKED], "")).await, "another byte range");
    let short = store("206 Partial Content", &["content-range: bytes 2-4/5", CHUNKED], "");
    refused(both(&short).await, "past the end");
    let longer = store("206 Partial Content", &["content-range: bytes 2-6/9", "content-length: 6"], "");
    refused(both(&longer).await, "not as long");
}

#[tokio::test]
async fn no_byte_beyond_the_range_is_handed_on() {
    let headers = ["content-range: bytes 2-6/9", CHUNKED];
    // The answer goes on, so nobody may wait for its end to find out.
    let longer = store("206 Partial Content", &headers, "3\r\nhel\r\n3\r\nlo!\r\n");
    let (text, error) = streamed(&longer, Some(2..7)).await;
    assert_eq!(text, "hel");
    assert!(error.unwrap().contains("longer than it may be"));
    let error = soon(longer.get_ranges(KEY, std::slice::from_ref(&(2..7)), None)).await.unwrap_err();
    assert!(error.to_string().contains("longer than it may be"), "{error}");

    let shorter = store("206 Partial Content", &headers, "3\r\nhel\r\n0\r\n\r\n");
    let (text, error) = streamed(&shorter, Some(2..7)).await;
    assert_eq!(text, "hel");
    assert!(error.unwrap().contains("ended too early"));
}

#[tokio::test]
async fn an_object_is_only_read_as_a_whole_within_its_bound() {
    let huge = store("200 OK", &["content-length: 1073741825"], "");
    assert!(soon(huge.get(KEY)).await.unwrap_err().to_string().contains("only read in parts"));
    // Neither do many parts together get around it, and nothing is asked for.
    const MIB: u64 = 1 << 20;
    let parts: Vec<_> = (0..65).map(|i| i * 32 * MIB..(i * 32 + 16) * MIB).collect();
    let refused = soon(huge.get_ranges(KEY, &parts, None)).await.unwrap_err();
    assert!(refused.to_string().contains("too many for one read"), "{refused}");
}

#[tokio::test]
async fn a_bad_key_is_refused_even_if_nothing_is_read() {
    let any = store("200 OK", &["content-length: 0"], "");
    let nothing = std::slice::from_ref(&(3..3));
    for ranges in [&[][..], nothing] {
        assert!(soon(any.get_ranges("../a", ranges, None)).await.is_err());
        assert_eq!(soon(any.get_ranges(KEY, ranges, None)).await.unwrap().len(), ranges.len());
    }
    assert!(soon(any.get_stream("../a", Some(3..3), None)).await.is_err());
    assert_eq!(streamed(&any, Some(3..3)).await, (String::new(), None));
}

/// An object of more than 1 GiB whose length nobody tells.
#[tokio::test]
async fn a_stream_of_unknown_length_has_no_bound() {
    const PART: usize = 1 << 20;
    const PARTS: usize = 1025;
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        serve(&mut stream, &format!("HTTP/1.1 200 OK\r\n{CHUNKED}\r\n\r\n")).unwrap();
        let part = [format!("{PART:x}\r\n").as_bytes(), &vec![7; PART], b"\r\n"].concat();
        (0..PARTS).for_each(|_| stream.write_all(&part).unwrap());
        stream.write_all(b"0\r\n\r\n").unwrap();
    });
    let store = HttpObjects::new(&format!("http://{address}"), "p", "token", None).unwrap();
    let mut parts = soon(store.get_stream(KEY, None, None)).await.unwrap();
    let mut len = 0;
    while let Some(part) = soon(parts.next()).await {
        len += part.unwrap().len();
    }
    assert_eq!(len, PART * PARTS);
}

#[tokio::test]
async fn the_size_of_an_object_comes_from_the_headers_alone() {
    // Nothing follows the headers of an answer to `HEAD`, whatever they say.
    for len in [0, 9, 5 << 30] {
        let some = store("200 OK", &[&format!("content-length: {len}"), "etag: \"v\""], "");
        let meta = soon(some.head(KEY)).await.unwrap().unwrap();
        assert_eq!((meta.len, meta.token.etag.as_str()), (len, "\"v\""));
    }
    let missing = store("404 Not Found", &["content-length: 0"], "");
    assert!(soon(missing.head(KEY)).await.unwrap().is_none());
    let silent = store("200 OK", &[CHUNKED], "");
    assert!(soon(silent.head(KEY)).await.unwrap_err().to_string().contains("no size"));
}

/// A store behind a server that takes one connection, and gives these answers on it in turn.
fn connected(answers: &'static [&'static str]) -> HttpObjects {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().unwrap();
        // The body comes later than its headers, so a reader that ignores it leaves it unread.
        for answer in answers.iter().cycle() {
            let (headers, body) = answer.split_once("\r\n\r\n").unwrap();
            if serve(&mut stream, &format!("{headers}\r\n\r\n")).is_err() {
                break;
            }
            std::thread::sleep(Duration::from_millis(20));
            stream.write_all(body.as_bytes()).unwrap();
        }
    });
    HttpObjects::new(&format!("http://{address}"), "p", "token", None).unwrap()
}

#[tokio::test]
async fn sizes_and_the_time_are_asked_for_over_one_connection() {
    let store = connected(&[
        "HTTP/1.1 200 OK\r\ncontent-length: 9\r\n\r\n",
        "HTTP/1.1 200 OK\r\ntl-store-time: 7\r\ncontent-length: 2\r\n\r\n[]",
    ]);
    for _ in 0..5 {
        assert_eq!(soon(store.head(KEY)).await.unwrap().unwrap().len, 9);
        assert_eq!(soon(store.server_time_ms()).await.unwrap(), 7);
    }
}

#[tokio::test]
async fn a_list_has_no_more_than_was_asked_for() {
    let body = r#"[{"key":"packs/a","size":1,"modified_ms":1},{"key":"packs/b","size":1,"modified_ms":1}]"#;
    let store = store("200 OK", &[&format!("content-length: {}", body.len())], body);
    assert_eq!(soon(store.list("packs/", None, 2)).await.unwrap().len(), 2);
    let error = soon(store.list("packs/", None, 1)).await.unwrap_err();
    assert!(error.to_string().contains("more objects"), "{error}");
}

#[tokio::test]
async fn an_object_that_is_there_already_is_only_taken_for_the_same_one() {
    let store = connected(&[
        "HTTP/1.1 412 Precondition Failed\r\ncontent-length: 0\r\n\r\n",
        "HTTP/1.1 200 OK\r\netag: \"v\"\r\ncontent-length: 5\r\n\r\nhello",
    ]);
    assert_eq!(soon(store.put(KEY, Payload::Bytes("hello".into()))).await.unwrap().etag, "\"v\"");
    // The same length proves nothing.
    for other in ["other", "hell"] {
        let error = soon(store.put(KEY, Payload::Bytes(other.into()))).await.unwrap_err();
        assert!(error.to_string().contains("another object"), "{error}");
    }
}
