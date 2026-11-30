use super::*;
use fg_model::record::JobState;

#[tokio::test]
async fn sqlite_records_round_trip_and_heads_are_atomic() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let c = Catalog::open(dir.path().join("c.sqlite").to_str().unwrap()).await?;
    let (a, b) = (c.create_table("a").await?, c.create_table("b").await?);
    assert_eq!((c.table_id("b").await?, c.table_id("x").await?), (Some(b), None));
    assert!(c.create_table("a").await.is_err(), "names are unique");
    assert!(c.table("a", TableKind::Editable).await? == a && c.table("a", TableKind::View).await.is_err());
    let (k1, k2) = (Key([1; 16]), Key([2; 16]));
    c.set_recipe(a, "y", k1, &Default::default()).await?;
    c.set_recipe(a, "y", k2, &Default::default()).await?;
    let recipes = c.recipes(a).await?.into_iter();
    let recipes: Vec<_> = recipes.map(|r| (r.column_name, r.op_key)).collect();
    assert_eq!(recipes, [("y".into(), k2)]);
    let job = Job {
        id: JobId(3),
        name: None,
        status: JobState::Running,
        submitted: Time(1),
        started: None,
        finished: None,
        git_commit: None,
        git_dirty_hash: None,
        bundle: None,
        client_host: None,
        pinned: false,
    };
    c.put_job(&job).await?;
    assert_eq!(c.job(JobId(3)).await?, Some(job));
    let file = File {
        table_id: a,
        id: FileId(17),
        fragment: FileId(16),
        version: 2,
        rows: 3,
        column_name: Some("y".into()),
        op_key: Some(k2),
        value_type: Some("Int64".into()),
        tail_start: 10,
        tail_end: 20,
    };
    let cov = Coverage {
        table_id: a,
        fragment: FileId(16),
        column_name: "y".into(),
        op_key: k2,
        files_read: "f16".into(),
        sample: None,
    };
    let advance = |table, from, to| Advance {
        table,
        from,
        to,
        rows: 1,
        job: Some(JobId(3)),
        files: vec![],
        coverage: vec![],
    };
    let mut first = advance(a, None, 2);
    (first.files, first.coverage) = (vec![file.clone()], vec![cov.clone()]);
    c.commit(&[first, advance(b, None, 1)]).await?;
    let heads = async || (c.head(a).await.unwrap(), c.head(b).await.unwrap());
    assert_eq!(heads().await, (Some(2), Some(1)));
    assert_eq!((c.files(a, 2).await?, c.coverage(a).await?), (vec![file.clone()], vec![cov]));
    assert_eq!(c.cell_runs(&[k2]).await?, std::slice::from_ref(&file));
    assert!(c.files(a, 1).await?.is_empty(), "files show from their version on");
    let stale = c.commit(&[advance(a, Some(2), 3), advance(b, Some(7), 8)]).await;
    assert!(stale.is_err());
    assert_eq!(heads().await, (Some(2), Some(1)), "a failed round moves no head");
    assert_eq!(c.versions(a).await?.len(), 1);
    Ok(())
}
