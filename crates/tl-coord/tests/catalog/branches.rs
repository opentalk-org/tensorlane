//! The Workbench branch list compares heads at the owner over a bounded walk,
//! and branch changes go through the same owner method as the CLI.
use super::*;
use tl_api::BranchChange;
use tl_core::Error;
use tl_store::{RefEdit, References};

/// One single-cell edit on `branch`: a new commit whose parent is its head.
async fn edit_on(s: &Store<Local>, branch: &str, id: &NodeId, value: &str) -> Result<()> {
    let target = TargetPort { node: id.clone(), port: None };
    let values = data(&[("one", vec![value])]);
    s.edit(s.head(branch)?, target, Edit::Replace { block: 0, column: 1, positions: vec![1], values })
        .await?;
    Ok(())
}

#[tokio::test]
async fn heads_report_bounded_ahead_behind_and_change_through_the_owner() -> Result<()> {
    let (root, s) = catalog();
    let (req, source, _) = audio::clips();
    initialize(&s, &req, &source).await?;
    let base = s.head("main")?.expected.unwrap();
    for name in ["exp", "long"] {
        s.edit_ref(RefEdit::Branch { head: s.head(name)?, from: base.clone() }).await?;
    }
    edit_on(&s, "exp", &source, "e1").await?;
    edit_on(&s, "exp", &source, "e2").await?;
    edit_on(&s, "main", &source, "m1").await?;
    // One commit past the walk: the shared base is out of reach.
    for i in 0..=tl_coord::BRANCH_WALK {
        edit_on(&s, "long", &source, &format!("l{i}")).await?;
    }
    let owner = tl_coord::Project::new(s.clone(), root.path().into(), root.path().into())?;
    let caller = Caller::unlimited("owner", s.store().clone());
    let heads = owner.branch_heads(&caller, "main")?;
    let find = |name: &str| heads.iter().find(|b| b.name == name).unwrap();
    let (exp, long, main) = (find("exp"), find("long"), find("main"));
    assert_eq!((exp.ahead, exp.behind, exp.unrelated, exp.protected), (Some(2), Some(1), false, false));
    assert_eq!(exp.head.commit, s.head("exp")?.expected.unwrap());
    assert_eq!((main.ahead, main.behind, main.protected), (Some(0), Some(0), true));
    assert_eq!((long.ahead, long.behind, long.unrelated), (None, None, false));
    // A missing selected branch shares nothing with any head; only a fully
    // read history is called unrelated.
    let absent = owner.branch_heads(&caller, "absent")?;
    assert!(absent.iter().all(|b| b.ahead.is_none() && b.unrelated == (b.name != "long")));

    let change = |branch: &'static str, change| owner.change_branch(&caller, branch, change);
    assert_eq!(change("exp", BranchChange::Reset(base.clone())).await?, Some(base.clone()));
    assert!(matches!(change("main", BranchChange::Delete).await, Err(Error::PermissionDenied(_))));
    assert_eq!(change("exp", BranchChange::Delete).await?, None);
    let missing = change("exp", BranchChange::FastForward(base)).await;
    assert!(matches!(missing, Err(Error::NotFound(_))), "{missing:?}");
    let names: Vec<String> = owner.branch_heads(&caller, "main")?.into_iter().map(|b| b.name).collect();
    assert_eq!(names, ["long", "main"]);
    Ok(())
}
