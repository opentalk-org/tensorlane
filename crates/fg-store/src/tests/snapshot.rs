use super::*;
use futures::future::try_join_all;
use object_store::memory::InMemory;
use std::sync::Arc;

#[tokio::test]
async fn head_advances_by_conditional_write_only() -> Result<()> {
    let store = Store::new(Arc::new(InMemory::new()), "memory:///")?;
    let racers = try_join_all((1..=8).map(|seq| advance(&store, seq))).await?;
    assert_eq!(head(&store).await?.map(|h| h.0), Some(8), "the newest racer wins: {racers:?}");
    assert!(!advance(&store, 5).await?, "an older snapshot never moves the head back");
    let dir = tempfile::tempdir().unwrap();
    let cat = Catalog::open(dir.path().join("c").to_str().unwrap()).await?;
    cat.create_table("kept").await?;
    snapshot(&cat, &store, 9).await?;
    cat.create_table("after").await.and(snapshot(&cat, &store, 4).await)?; // an older snapshot, not the head
    let back = Catalog::open(restore(&store, dir.path()).await?.unwrap().to_str().unwrap()).await?;
    assert!(back.table_id("kept").await?.is_some() && back.table_id("after").await?.is_none(), "head 9 kept");
    assert_eq!(restore(&Store::new(Arc::new(InMemory::new()), "memory:///")?, dir.path()).await?, None);
    Ok(())
}
