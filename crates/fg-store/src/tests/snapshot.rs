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

#[tokio::test]
async fn the_head_brings_its_snapshot_in_the_same_round_trip() -> Result<()> {
    let (store, dir, fresh) = (Store::new(Arc::new(InMemory::new()), "memory:///")?, tempdir(), tempdir());
    let cat = Catalog::open(dir.path().join("catalog.sqlite").to_str().unwrap()).await?;
    cat.create_table("kept").await.and(snapshot(&cat, &store, 9).await)?;
    snapshot(&cat, &store, 4).await?; // an older snapshot is not the head, nor its copy
    let n = newest(&store).await?.unwrap();
    assert!(n.seq == 9 && n.packed.is_some(), "read beside the head: {}", n.seq);
    store.put(&latest_path(), Bytes::from([&3u64.to_le_bytes()[..], &b"stale"[..]].concat())).await?;
    let n = newest(&store).await?.unwrap();
    assert!(n.seq == 9 && n.packed.is_none(), "a copy of another seq is not taken");
    let back = Catalog::open(fresh.path().join("catalog.sqlite").to_str().unwrap()).await?;
    assert!(recover(back, &store, Some(n)).await?.table_id("kept").await?.is_some(), "the head's file then");
    Ok(())
}

#[tokio::test]
async fn an_empty_catalog_recovers_from_the_head_and_a_used_one_stays() -> Result<()> {
    let (store, dir, other) = (Store::new(Arc::new(InMemory::new()), "memory:///")?, tempdir(), tempdir());
    let used = Catalog::open(other.path().join("catalog.sqlite").to_str().unwrap()).await?;
    used.create_table("mine").await?;
    let empty = Catalog::open(dir.path().join("catalog.sqlite").to_str().unwrap()).await?;
    assert!(
        recover(empty.clone(), &store, newest(&store).await?).await?.table_id("kept").await?.is_none(),
        "no snapshot yet"
    );
    let cat = Catalog::open(other.path().join("source.sqlite").to_str().unwrap()).await?;
    cat.create_table("kept").await.and(snapshot(&cat, &store, 1).await)?;
    assert!(
        recover(empty, &store, newest(&store).await?).await?.table_id("kept").await?.is_some(),
        "a fresh host restores"
    );
    assert!(
        recover(used, &store, newest(&store).await?).await?.table_id("kept").await?.is_none(),
        "a used catalog stays"
    );
    Ok(())
}

#[tokio::test]
async fn a_fresh_host_replays_the_edit_log_past_its_snapshot_in_order() -> Result<()> {
    use crate::catalog::RoundRecord;
    use crate::reconcile::{CatalogEdit as E, PROJECT};
    let (store, dir, fresh) = (Store::new(Arc::new(InMemory::new()), "memory:///")?, tempdir(), tempdir());
    let cat = Catalog::open(dir.path().join("catalog.sqlite").to_str().unwrap()).await?;
    let (old, _) = crate::auth::mint(fg_model::rpc::TokenKind::Owner, None, &[], None);
    let edits = vec![(PROJECT, E::Token(old.clone()))];
    log(&store, 1, &edits).await?;
    cat.commit(&RoundRecord { edits, logged: Some(1), ..Default::default() }).await?;
    let empty = cat.create_table("t").await?; // a table that never has data
    snapshot(&cat, &store, 1).await?;
    let (token, _) = crate::auth::mint(fg_model::rpc::TokenKind::Client, None, &[], None);
    let revoked = fg_model::fleet::Token { revoked: Some(crate::catalog::now()), ..old.clone() };
    let mut edits = vec![(PROJECT, E::Token(token.clone())), (PROJECT, E::Token(revoked.clone()))];
    edits.push(cat.renamed("t", "t2").await?);
    log(&store, 3, &edits).await?;
    cat.commit(&RoundRecord { edits, logged: Some(3), ..Default::default() }).await?;
    let back = Catalog::open(fresh.path().join("catalog.sqlite").to_str().unwrap()).await?;
    let back = recover(back, &store, newest(&store).await?).await?;
    let tokens = back.rows::<fg_model::fleet::Token>(Default::default()).await?;
    assert!(tokens.contains(&token), "a token made after the snapshot is replayed: {tokens:?}");
    assert!(tokens.contains(&revoked), "the revoke is replayed, and object 1 (covered) is not: {tokens:?}");
    assert_eq!(back.table_id("t2").await?, Some(empty), "the rename of a table with no data is replayed");
    Ok(())
}

fn tempdir() -> tempfile::TempDir {
    tempfile::tempdir().unwrap()
}
