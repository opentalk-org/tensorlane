//! Blocks staged to share the next block's upload are bounded and must be
//! completed by that upload before the output can close.
use super::{
    assigned::{dest, job},
    *,
};
use futures::stream;

#[tokio::test]
async fn staged_blocks_must_be_shared_and_completed_before_finish() -> Result<()> {
    let (_root, s) = store();
    let head = s.head("main")?;
    s.begin_run(&head, &git("shared"), None, Some(("plan", 0)))?;
    let fields = schema()[1..].to_vec();
    let mut op = job();
    op.outputs.insert(String::new(), fields.clone());
    // Each check takes a newly issued grant's writer; grants stay alive.
    let issue = || s.grant_job(&head, "shared", &op, &dest(&op).unit, |_| None, None);
    let input = batch(vec![0], vec![7]).project(&[1]).unwrap();
    let (mut info, _) =
        tl_stream::BlockInfo::encode(&fields, None, stream::iter([Ok(input)])).try_next().await?.unwrap();
    let (_a, first) = issue()?;
    assert!(
        matches!(first.blocks()?.stage(info.clone().into()), Err(Error::Definition(e)) if e.contains("shared"))
    );
    info.share(true);
    let (_b, second) = issue()?;
    assert!(
        matches!(second.blocks()?.reserve(info.clone().into()), Err(Error::Definition(e)) if e.contains("cannot be shared"))
    );
    let (_c, third) = issue()?;
    let staged = third.blocks()?.stage(info.into())?;
    assert!(matches!(staged.finish().await, Err(Error::Definition(e)) if e.contains("never completed")));
    Ok(())
}
