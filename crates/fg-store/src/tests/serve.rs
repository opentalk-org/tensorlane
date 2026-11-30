use super::*;
use fg_model::{Error, formats::Span, ids::FileId, rpc::TokenKind};
use futures::TryStreamExt;

fn grant(kind: TokenKind, org: &str) -> Grant {
    Grant { id: "t".into(), kind, org: Some(org.into()), hosts: vec![], policy: None }
}

#[tokio::test]
async fn serve_streams_arrow_and_bytes_after_auth() -> Result<()> {
    let s = fg_testkit::TempStore::default();
    let store = Store::new(std::sync::Arc::new(s.faults.clone()), &s.url)?;
    let cat = Catalog::open(s.dir.path().join("c.sqlite").to_str().unwrap()).await?;
    let (ok, other) = (grant(TokenKind::Client, LOCAL_ORG), grant(TokenKind::Client, "other"));
    let q = "SELECT * FROM unnest(range(0, 100000)) AS t(n)";
    let batches: Vec<RecordBatch> =
        serve_sql(&store, &cat, &ok, q, &Params::None).await?.try_collect().await?;
    assert!(batches.len() > 1, "results arrive as several batches");
    assert_eq!(batches.iter().map(|b| b.num_rows()).sum::<usize>(), 100_000);
    let denied = serve_sql(&store, &cat, &other, q, &Params::None).await.map(drop);
    assert!(matches!(denied, Err(Error::Denied(_))), "another org gets only an error");
    let bytes: Vec<u8> = (0..=255).cycle().take(1 << 20).collect();
    let span = Span { pack: FileId(5), off: 1000, len: 600_000 };
    store.put(&pack_path(span.pack), bytes.clone().into()).await?;
    let read = async |g: Grant, r: Range<u64>| {
        let chunks: Vec<Bytes> = serve_blob(&store, &g, LOCAL_ORG, span, r).await?.try_collect().await?;
        Ok::<_, Error>((chunks.len(), chunks.concat()))
    };
    let (n, got) = read(ok.clone(), 10..600_000).await?;
    assert_eq!((n > 1, &got[..]), (true, &bytes[1010..601_000]), "ranges stream in pieces");
    assert_eq!(read(ok.clone(), 599_990..700_000).await?.1, &bytes[600_990..601_000], "clipped to the blob");
    assert!(matches!(read(other, 0..10).await, Err(Error::Denied(_))));
    let node = grant(TokenKind::Node, LOCAL_ORG);
    assert!(
        serve_sql(&store, &cat, &node, q, &Params::None).await.is_err(),
        "nodes serve, they do not query"
    );
    Ok(())
}
