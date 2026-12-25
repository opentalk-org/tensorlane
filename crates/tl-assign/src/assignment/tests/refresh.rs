use crate::assignment::refresh::*;

#[tokio::test]
async fn sparse_offsets_restart_at_each_live_block() -> Result<()> {
    let actions = [1, 0, -1, 1, -1, 0, 1, 1, -1];
    for cut in 0..=actions.len() {
        let mut decisions =
            stream::iter([Ok(actions[..cut].to_vec()), Ok(vec![]), Ok(actions[cut..].to_vec()), Ok(vec![])])
                .boxed();
        let mut pending = Vec::new().into_iter();
        for (width, want) in [
            (2, (vec![0], vec![])),
            (0, (vec![], vec![])),
            (3, (vec![1], vec![0, 2])),
            (4, (vec![1, 2], vec![3])),
        ] {
            assert_eq!(block_actions(width, &mut pending, &mut decisions).await?, want);
        }
        finish_actions(pending, decisions).await?;
    }
    Ok(())
}

#[tokio::test]
async fn rejected_actions_never_close_a_partial_selection() {
    async fn ingest(frames: Vec<Result<Vec<i8>>>) -> Result<()> {
        let mut pending = Vec::new().into_iter();
        let mut stream = stream::iter(frames).boxed();
        block_actions(2, &mut pending, &mut stream).await?;
        finish_actions(pending, stream).await
    }
    assert!(ingest(vec![Ok(vec![1])]).await.is_err(), "short mask");
    assert!(ingest(vec![Ok(vec![1, 2])]).await.is_err(), "unknown action");
    assert!(ingest(vec![Ok(vec![1, 0, 0])]).await.is_err(), "extra in frame");
    assert!(ingest(vec![Ok(vec![1, 0]), Ok(vec![-1])]).await.is_err(), "extra frame");
    assert!(matches!(
        ingest(vec![Ok(vec![1, 0]), Err(Error::VersionGone("gone".into()))]).await,
        Err(Error::VersionGone(_))
    ));
}
