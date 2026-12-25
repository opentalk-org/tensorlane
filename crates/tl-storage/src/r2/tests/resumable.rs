use super::*;
#[test]
fn require_exact_resumable_prefix_and_final_generation() {
    let mut headers = HeaderMap::new();
    headers.insert(header::RANGE, HeaderValue::from_static("bytes=0-262143"));
    assert_eq!(acknowledged(308, &headers, UNIT, false).unwrap(), "bytes=0-262143");
    assert!(acknowledged(308, &headers, 2 * UNIT, false).is_err());
    assert!(acknowledged(308, &headers, UNIT, true).is_err());
    headers.insert(header::ETAG, HeaderValue::from_static("\"opaque\""));
    assert!(acknowledged(200, &headers, UNIT, true).is_err());
    headers.insert("x-goog-generation", 17u64.into());
    assert_eq!(acknowledged(201, &headers, UNIT, true).unwrap(), "17:\"opaque\"");
    assert!(acknowledged(201, &headers, UNIT, false).is_err());
    assert!(matches!(acknowledged(412, &headers, UNIT, true), Err(Error::PlanStale)));
}

#[tokio::test]
async fn local_pending_tail_is_fenced_before_commit() {
    let mut pending = Pending::default();
    assert!(pending.push("", &[]).await.is_err());
    assert!(!pending.push("", b"tail").await.unwrap().is_empty());
    assert!(matches!(pending.finish("", 5).await, Err(Error::PlanStale)));
    assert!(pending.push("", b"more").await.is_err());
}

#[test]
fn resume_only_within_the_inflight_prefix() {
    let mut headers = HeaderMap::new();
    assert_eq!(prefix(&headers, 0, UNIT).unwrap(), 0);
    assert!(prefix(&headers, UNIT, UNIT * 2).is_err());
    headers.insert(header::RANGE, HeaderValue::from_static("bytes=0-42"));
    assert_eq!(prefix(&headers, 0, UNIT).unwrap(), 43);
    assert!(prefix(&headers, 44, UNIT).is_err());
    assert!(prefix(&headers, 0, 42).is_err());
    headers.insert(header::RANGE, HeaderValue::from_static("bytes=0-18446744073709551615"));
    assert!(prefix(&headers, 0, UNIT).is_err());
}

#[test]
fn restrict_session_grants_and_chunk_boundaries() {
    let url = "https://storage.googleapis.com/audio/files/record?upload_id=test";
    assert!(session(url).is_ok());
    for invalid in [
        url.replace("https:", "http:"),
        url.replace("upload_id", "key"),
        url.replace("googleapis.com", "example.org"),
        format!("{url}&acl"),
        format!("{url}#extra"),
    ] {
        assert!(session(&invalid).is_err());
    }
    assert_eq!(range(0, UNIT, None).unwrap().1, "bytes 0-262143/*");
    assert_eq!(range(UNIT, 1, Some(UNIT + 1)).unwrap().1, "bytes 262144-262144/262145");
    assert!(range(0, 1, Some(2)).is_err());
    assert!(range(UNIT, UNIT, Some(UNIT + 1)).is_err());
    assert!(range(1, UNIT, None).is_err());
    assert!(range(0, MAX_CHUNK + 1, None).is_err());
}
