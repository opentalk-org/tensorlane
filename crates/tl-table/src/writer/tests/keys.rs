use crate::writer::keys::*;
#[tokio::test]
async fn replay_preserves_every_digest_across_spill_and_tail() -> Result<()> {
    let mut used = 0;
    let mut keys = Keys::default();
    let n = 2 * CHUNK / WIDTH + 17;
    let digest = |i: usize| blake3::hash(&i.to_le_bytes()).to_hex();
    for i in 0..n {
        keys.push(digest(i).as_str(), &mut used).await?;
    }
    assert_eq!(keys.len(), n as u64);
    assert_eq!(keys.spilled, CHUNK * 2);
    for i in 0..n {
        assert_eq!(keys.at(i as u64).await?, digest(i).as_bytes());
    }
    assert_eq!(used, n * WIDTH);
    Ok(())
}

#[tokio::test]
async fn capacity_covers_sibling_ports() -> Result<()> {
    let mut used = LIMIT - WIDTH;
    let mut a = Keys::default();
    let mut b = Keys::default();
    a.push(&"a".repeat(WIDTH), &mut used).await?;
    assert!(b.push(&"b".repeat(WIDTH), &mut used).await.is_err());
    assert_eq!((a.len(), b.len(), used), (1, 0, LIMIT));
    Ok(())
}
