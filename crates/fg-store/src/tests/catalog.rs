use super::*;
use crate::reconcile::CatalogEdit;

#[tokio::test]
async fn sqlite_records_round_trip_and_heads_are_atomic() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let c = Catalog::connect(&format!("sqlite://{}", dir.path().join("c.sqlite").display())).await?;
    let (a, b) = (c.create_table("a").await?, c.create_table("b").await?);
    assert_eq!((c.table_id("b").await?, c.table_id("x").await?), (Some(b), None));
    assert!(c.create_table("a").await.is_err(), "names are unique");
    assert!(c.table("a", TableKind::Editable).await? == a && c.table("a", TableKind::View).await.is_err());
    let (k1, k2) = (Key([1; 16]), Key([2; 16]));
    c.set_recipe(a, "y", k1, &Default::default()).await?;
    c.set_recipe(a, "y", k2, &Default::default()).await?;
    let recipes: Vec<_> = c.recipes(a).await?.into_iter().map(|r| (r.column_name, r.op_key)).collect();
    assert_eq!(recipes, [("y".into(), k2)]);
    let file = File {
        table_id: a,
        id: FileId(17),
        fragment: FileId(16),
        column_name: Some("y".into()),
        op_key: Some(k2),
        value_type: Some(crate::schema::field_text(&arrow_schema::Field::new(
            "y",
            arrow_schema::DataType::Int64,
            true,
        ))),
        version: 2,
        rows: 3,
        tail_start: 10,
        tail_end: 20,
        size: 30,
        retired: None,
        extra: "[]".into(),
        span: String::new(),
    };
    let cov = Coverage {
        table_id: a,
        fragment: FileId(16),
        column_name: "y".into(),
        op_key: k2,
        files_read: "f16".into(),
        sample: None,
        recipe: k2,
    };
    let advance = |table, from, to, lance| Advance {
        table,
        from,
        to,
        lance,
        kind: VersionKind::Job,
        rows: 1,
        job: Some(JobId(3)),
        files: vec![],
        coverage: vec![],
    };
    let mut first = advance(a, None, 2, Some(2));
    (first.files, first.coverage) = (vec![file.clone()], vec![cov.clone()]);
    let advances = vec![first, advance(b, None, 1, Some(1))];
    c.commit(&RoundRecord { round: 1, advances, ..Default::default() }).await?;
    let heads = async || (c.head(a).await.unwrap(), c.head(b).await.unwrap());
    assert_eq!(heads().await, (Some(2), Some(1)));
    assert_eq!((c.files(a, 2).await?, c.coverage(a).await?), (vec![file.clone()], vec![cov]));
    assert_eq!(c.cell_runs(&[k2]).await?, std::slice::from_ref(&file));
    assert!(c.files(a, 1).await?.is_empty(), "files show from their version on");
    let (advances, retired) = (vec![advance(a, Some(2), 3, None)], vec![(a, FileId(17))]);
    c.commit(&RoundRecord { advances, retired, ..Default::default() }).await?;
    assert_eq!(c.head_row(a).await?.map(|h| (h.version, h.lance)), Some((3, 2)), "O-D1");
    assert!(c.files(a, 3).await?.is_empty() && c.files(a, 2).await?[0].retired == Some(3));
    let advances = vec![advance(a, Some(3), 4, None), advance(b, Some(7), 8, None)];
    assert!(c.commit(&RoundRecord { advances, ..Default::default() }).await.is_err());
    assert_eq!(heads().await, (Some(3), Some(1)), "a failed round moves no head");
    assert_eq!(c.versions(a).await?.len(), 2);
    let edits = |e: Vec<(TableId, CatalogEdit)>| RoundRecord { edits: e, ..Default::default() };
    let at = crate::catalog::now();
    c.commit(&edits(vec![(a, CatalogEdit::RemoveRecipe { column: "y".into(), at })])).await?;
    assert!(c.recipes(a).await?.is_empty() && c.coverage(a).await?.is_empty(), "del t[y]");
    c.commit(&edits(vec![c.renamed("b", "b2").await?])).await?;
    c.commit(&edits(vec![c.dropped("b2").await?])).await?;
    assert!(c.table_id("b2").await?.is_none() && c.renamed("a", "a").await.is_err());
    Ok(())
}

#[tokio::test]
async fn a_catalog_from_before_writer_graphs_opens_and_keeps_its_writers() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("c.sqlite").display().to_string();
    let c = Catalog::open(&path).await?;
    let t = c.create_table("t").await?;
    let Pool::Lite(pool) = &c.pool else { unreachable!() };
    sqlx::raw_sql("ALTER TABLE writers DROP COLUMN ir; ALTER TABLE writers DROP COLUMN bundle")
        .execute(pool)
        .await
        .unwrap();
    let old = "INSERT INTO writers (table_id, name, rank, source, defined) VALUES (1, 't', 1, 's', 5)";
    sqlx::raw_sql(old).execute(pool).await.unwrap();
    pool.close().await;
    let c = Catalog::open(&path).await?;
    let q = fg_model::record::Query { filter: Some(format!("table_id = {}", t.0)), ..Default::default() };
    let writers = c.rows::<fg_model::fleet::Writer>(q).await?;
    assert_eq!(
        writers.iter().map(|w| (&w.source[..], w.ir.as_deref(), w.bundle.as_deref())).collect::<Vec<_>>(),
        [("s", None, None)]
    );
    Ok(())
}

#[tokio::test]
async fn a_new_tables_first_block_chunk_is_reserved_by_its_create() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let c = Catalog::connect(&format!("sqlite://{}", dir.path().join("c.sqlite").display())).await?;
    let [(t, first)] = &c.tables_of(&["t"], TableKind::Editable, 64).await?[..] else { panic!("one") };
    assert_eq!(first, &Some(1..65), "the create's transaction reserved them");
    let counter = crate::tables::block_counter(*t);
    assert_eq!(c.reserve(&counter, 1).await?, 65..66, "durably: a later reservation follows");
    let again = c.tables_of(&["t"], TableKind::Editable, 64).await?;
    assert_eq!(again, [(*t, None)], "an existing table reserves nothing");
    Ok(())
}

#[tokio::test]
async fn named_version_resolves_numbers_jobs_and_gone_versions() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let c = Catalog::connect(&format!("sqlite://{}", dir.path().join("c.sqlite").display())).await?;
    let t = c.create_table("t").await?;
    let job = JobId(9);
    for (v, j) in [(2, None), (4, Some(job)), (6, Some(job))] {
        let adv = Advance {
            table: t,
            from: (v > 2).then_some(v - 2),
            to: v,
            lance: Some(v),
            kind: VersionKind::Job,
            rows: 1,
            job: j,
            files: vec![],
            coverage: vec![],
        };
        c.commit(&RoundRecord { round: v, advances: vec![adv], ..Default::default() }).await?;
    }
    assert_eq!(crate::versions::named(&c, t, "t", "2").await?, Ok(2));
    assert_eq!(crate::versions::named(&c, t, "t", "3").await?, Err(true));
    assert_eq!(crate::versions::named(&c, t, "t", "9").await?, Err(false));
    assert_eq!(crate::versions::named(&c, t, "t", &job.to_string()).await?, Ok(6));
    assert_eq!(crate::versions::named(&c, t, "t", "release-v1").await?, Err(false));
    c.set_tag("release-v1", job).await?;
    assert_eq!(c.tag_job("release-v1").await?, Some(job));
    assert_eq!(crate::versions::named(&c, t, "t", "release-v1").await?, Ok(6));
    let pinned =
        crate::sqltext::pinned("SELECT * FROM t FOR VERSION AS OF 'release-v1'", &Default::default())?;
    assert_eq!(pinned, [("t".to_owned(), "release-v1".to_owned())]);
    Ok(())
}
