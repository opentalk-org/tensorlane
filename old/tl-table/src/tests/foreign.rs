//! Grants of large tables from other stores: only serialized grants cross, and
//! later pages come from the store that owns each table.
use crate::{remote::*, tables::tables};
use arrow_array::{Int64Array, cast::AsArray, types::Int64Type};
use futures::TryStreamExt;
use std::sync::Arc;
use tl_graph::{Field, LineageId, TypeSpec};
use tl_owner::Owner;

const ROWS: i64 = 600 * 2048 + 7;

struct Origin {
    dir: tempfile::TempDir,
    root: Hash,
    issued: IssuedGrants,
    reads: QueryGrants,
    id: tl_run::StoreId,
}

/// A store with one table of several grant pages, counting up from `first`.
async fn origin(first: i64) -> Result<Origin> {
    let dir = tempfile::tempdir().unwrap();
    let (objects, _) = tl_storage::Local::open(dir.path().join("objects"), 3, 32 << 20)?;
    let store = Owner::create(dir.path().join("catalog"), objects)?;
    let values = Arc::new(Int64Array::from_iter_values(first..first + ROWS)) as arrow_array::ArrayRef;
    let batch = RecordBatch::try_from_iter([("a", values)]).unwrap();
    let root = tables(&store).ingest(&LineageId("foreign".into()), &schema(), &batch).await?.content;
    let issued = IssuedGrants::interactive(&store, &[root.clone()].into(), None, None, true, Arc::new(()))?;
    let mut reads: QueryGrants = serde_json::from_slice(&serde_json::to_vec(&issued).unwrap()).unwrap();
    assert!(reads.paged() && reads.pager().is_none());
    let id = tl_pack::Scoped::store(&store).clone();
    reads.bind_override(dir.path(), &id)?;
    Ok(Origin { dir, root, issued, reads, id })
}

fn schema() -> Vec<Field> {
    vec![Field::new("a", TypeSpec::Int)]
}

async fn read(grants: &IssuedGrants, root: &str) -> Result<Vec<i64>> {
    let (root, schema) = (root.to_owned(), schema());
    let batches: Vec<RecordBatch> =
        grants.scan(Scan { root: &root, projection: &[0], schema: &schema }).try_collect().await?;
    Ok(batches.iter().flat_map(|b| b.column(0).as_primitive::<Int64Type>().values().to_vec()).collect())
}

#[tokio::test]
async fn foreign_scans_read_every_page_from_the_store_that_owns_them() -> Result<()> {
    // Regression: SQL over two stores dropped the later pages of a large
    // foreign table and returned only the rows of its first grant message.
    let mut merged = IssuedGrants::default();
    // The same table in both stores: only the prefix tells them apart.
    let origins = [origin(0).await?, origin(0).await?, origin(5_000_000).await?];
    assert_eq!(origins[0].root, origins[1].root);
    let mut expected = Vec::new();
    for (i, origin) in origins.into_iter().enumerate() {
        let (mut reads, owner) = (origin.reads, origin.issued.reads.pager().unwrap());
        // The relay carries each later page as serialized grants too.
        reads.set_pager(Arc::new(move |root, start| {
            let page = owner(root, start);
            Box::pin(async move {
                Ok(serde_json::from_slice(&serde_json::to_vec(&page.await?).unwrap()).unwrap())
            })
        }));
        reads.bind_override(origin.dir.path(), &origin.id)?;
        merged.merge(&i.to_string(), reads)?;
        expected.push((format!("{i}/{}", origin.root), if i == 2 { 5_000_000 } else { 0 }, origin.dir));
    }
    for (root, first, _dir) in &expected {
        assert!(read(&merged, root).await?.into_iter().eq(*first..first + ROWS), "{root}");
    }
    Ok(())
}

#[tokio::test]
async fn a_foreign_scan_without_later_pages_fails_instead_of_ending_early() -> Result<()> {
    let origin = origin(0).await?;
    let mut merged = IssuedGrants::default();
    merged.merge("0", origin.reads)?;
    let error = read(&merged, &format!("0/{}", origin.root)).await.unwrap_err();
    assert!(error.to_string().contains("coordinator channel"), "{error}");
    Ok(())
}
