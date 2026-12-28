use super::*;

fn upload(widths: &[u64]) -> (Receipts, Vec<Part>) {
    let mut receipts = Receipts::new();
    let mut parts = Vec::new();
    for (i, &length) in widths.iter().enumerate() {
        let number = i as u32 + 1;
        let etag = format!(r#""p&{number}""#);
        receipts.insert(number, Some((etag.clone(), length)));
        parts.push(Part { number, etag });
    }
    (receipts, parts)
}

#[test]
fn r2_completion_requires_every_current_part_in_order() {
    let (mut current, mut parts) = upload(&[MIN_PART, MIN_PART, 3]);
    let (body, size) = manifest(&current, &parts).unwrap();
    assert_eq!(size, 2 * MIN_PART + 3);
    assert!(body.starts_with("<CompleteMultipartUpload><Part><PartNumber>1</PartNumber>"));
    assert_eq!(body.matches("<Part>").count(), 3);
    assert!(body.contains("p&amp;2"));
    assert!(manifest(&current, &parts[..2]).is_err());
    parts.swap(0, 1);
    assert!(manifest(&current, &parts).is_err());
    parts.swap(0, 1);
    parts[2].number = 2;
    assert!(manifest(&current, &parts).is_err());
    parts[2].number = 3;
    current.insert(2, Some((r#""replacement""#.into(), MIN_PART)));
    assert!(matches!(manifest(&current, &parts), Err(Error::PlanStale)));
    current.insert(2, None);
    assert!(matches!(manifest(&current, &parts), Err(Error::PlanStale)));
}

#[test]
fn r2_part_limits_allow_a_short_tail_only() {
    for widths in [&[][..], &[1, 1], &[MIN_PART, MIN_PART + 1, 1]] {
        let (r, p) = upload(widths);
        assert!(manifest(&r, &p).is_err());
    }
    let (r, p) = upload(&[3]);
    assert_eq!(manifest(&r, &p).unwrap().1, 3);
    let (r, p) = upload(&[MAX_PART; 1025]);
    assert!(manifest(&r, &p).is_err());
}

#[test]
fn r2_xml_rejects_embedded_errors_and_extra_roots() {
    let xml = br#"<?xml version="1.0"?>
<InitiateMultipartUploadResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
    <Bucket>bucket</Bucket><Key>a&amp;b</Key><UploadId>id/+=</UploadId>
</InitiateMultipartUploadResult>"#;
    let UploadReply::Started { key, id } = decode(xml).unwrap() else { panic!() };
    assert_eq!(key.as_deref(), Some("a&b"));
    assert_eq!(id, "id/+=");
    let xml =
        "<CompleteMultipartUploadResult><ETag>&quot;value-1&quot;</ETag></CompleteMultipartUploadResult>";
    let UploadReply::Completed { etag, .. } = decode(xml.as_bytes()).unwrap() else { panic!() };
    assert_eq!(etag, r#""value-1""#);
    assert!(decode::<UploadReply>(b"<Error><ETag>fake</ETag></Error>").is_err());
    assert!(decode::<UploadReply>(format!("{xml}<Error/>").as_bytes()).is_err());
    assert!(decode::<UploadReply>(b"<CompleteMultipartUploadResult/>").is_err());
}

#[test]
fn bearer_urls_bind_exact_range_or_length_without_disclosing_secret() -> Result<()> {
    let signer = R2 {
        provider: "r2".into(),
        client: crate::http_client(1)?,
        region: "auto".into(),
        bucket: Url::parse("http://127.0.0.1:10001/bucket").unwrap(),
        credentials: Credentials::new("test-id", "test-secret", None, None, "test"),
        slots: Arc::new(Semaphore::new(1)),
        limit: 32,
    };
    let key = "test/input";
    let etag = "\"revision\"";
    let read = signer.read_url(key, etag, &(3..10))?;
    let write = signer.write_url(key, 7)?;
    for (url, headers) in [(&read, "host;if-match;range"), (&write, "content-length;host;if-none-match")] {
        let url = Url::parse(url).unwrap();
        assert_eq!(url.path(), "/bucket/test/input");
        assert!(!url.as_str().contains("test-secret"));
        let fields = url.query_pairs().collect::<tl_core::Map<_, _>>();
        assert_eq!(fields["X-Amz-Expires"], "900");
        assert_eq!(fields["X-Amz-SignedHeaders"], headers);
        assert_eq!(fields["X-Amz-Signature"].len(), 64);
    }
    assert!(read != signer.read_url(key, etag, &(4..11))?);
    assert!(read != signer.read_url(key, "\"changed\"", &(3..10))?);
    assert!(write != signer.write_url(key, 8)?);
    assert!(signer.write_url(key, 33).is_err());
    assert!(signer.read_url(key, etag, &(0..33)).is_err());
    assert!(signer.read_url(key, "*", &(0..1)).is_err());
    assert!(signer.read_url(key, etag, &(0..0)).is_err());
    assert!(signer.write_url("../other", 1).is_err());
    Ok(())
}

#[test]
fn bucket_scopes_sign_only_selected_origins() -> Result<()> {
    let keys = || BucketKeys {
        access_key_id: "test".into(),
        secret_access_key: "secret".into(),
        session_token: None,
    };
    let mut target = Bucket {
        provider: "s3".into(),
        name: "my-bucket".into(),
        account_id: None,
        region: Some("eu-central-1".into()),
        endpoint: None,
    };
    let read = target.open(keys(), 1, 128)?.read_url("test", "\"revision\"", &(0..10))?;
    let parsed = Url::parse(&read).unwrap();
    assert_eq!(parsed.host_str(), Some("s3.eu-central-1.amazonaws.com"));
    assert!(parsed.query_pairs().any(|(k, v)| k == "X-Amz-Credential" && v.contains("/eu-central-1/s3/")));
    target.endpoint = Some("http://192.0.2.1:5000".into());
    assert!(target.open(keys(), 1, 128).is_err());
    target.endpoint = None;
    target.region = None;
    target.provider = "gcs".into();
    let write = target.open(keys(), 1, 128)?.write_url("test", 8)?;
    let parsed = Url::parse(&write).unwrap();
    assert_eq!(parsed.host_str(), Some("storage.googleapis.com"));
    assert!(parsed.query_pairs().any(|(k,v)|k=="X-Amz-SignedHeaders" && v=="content-length;host;x-goog-if-generation-match"));
    Ok(())
}
