mod common;
use arrow_array::{RecordBatch, cast::AsArray, types::Int64Type};
use common::{batch, schema, store};
use futures::TryStreamExt;
use tl_catalog::TableRoot;
use tl_core::Result;
use tl_graph::{LineageId, TargetPort};
use tl_pack::ArtifactReader;
use tl_storage::Local;
use tl_store::{Edit, Editable, Store};
use tl_work::Scan;

fn delete(keys: Vec<i64>) -> Edit<RecordBatch> {
    let labels = vec![0; keys.len()];
    Edit::DeleteKeys(batch(keys, labels).project(&[0]).unwrap())
}

async fn records(s: &Store<Local>, root: &TableRoot) -> Result<Vec<(i64, i64)>> {
    let mut rows = Vec::new();
    let mut scan = s.scan(Scan { root: &root.content, schema: &schema(), projection: &[1, 0] });
    while let Some(b) = scan.try_next().await? {
        let col = |i| b.column(i).as_primitive::<Int64Type>().values().iter().copied();
        rows.extend(col(1).zip(col(0)));
    }
    Ok(rows)
}

#[tokio::test]
async fn opposing_visibility_vectors_preserve_different_cells_on_one_live_id() -> Result<()> {
    let (_dir, s) = store();
    let id = LineageId("parent".into());
    let source = LineageId("view".into());
    let initial = s.tables().ingest(&id, &schema(), &batch(vec![0, 1, 2], vec![0, 1, 2])).await?;
    let remove = async |node: &LineageId, root: &TableRoot, key| {
        s.history().put_source(&s.head("main")?, node, root)?;
        let target = TargetPort { node: node.clone(), port: None };
        let commit = s.edit(s.head("main")?, target, delete(vec![key])).await?;
        Ok::<TableRoot, tl_core::Error>(
            s.history().snapshot(&commit)?.nodes[node].tables[""].root.clone().unwrap(),
        )
    };
    let left = remove(&id, &initial, 2).await?;
    let right = remove(&id, &initial, 0).await?;
    let data = batch(vec![10, 20], vec![31, 47]);
    let a = s.tables().aligned(&left, &schema(), &data).await?;
    let b = s.tables().aligned(&right, &schema(), &data).await?;
    let x = remove(&source, &a, 10).await?;
    let y = remove(&source, &b, 20).await?;
    assert_eq!(s.tables().row_ids(&x.content, 0)?, [1]);
    assert_eq!(s.tables().row_ids(&y.content, 0)?, [1]);
    assert_eq!(x.domain, y.domain);
    assert_eq!(records(&s, &x).await?, [(20, 47)]);
    assert_eq!(records(&s, &y).await?, [(10, 31)], "opposite deletion returned another cell");
    for i in [0, 1] {
        assert_ne!(x.columns[i], y.columns[i], "aliased projected values");
    }
    Ok(())
}

#[tokio::test]
async fn empty_histories_do_not_reuse_allocated_identities() -> Result<()> {
    let (_dir, s) = store();
    let id = LineageId("source".into());
    let target = TargetPort { node: id.clone(), port: None };
    let mut commits = Vec::new();
    for n in [2, 3] {
        let keys = (0..n).collect::<Vec<_>>();
        let root = s.tables().ingest(&id, &schema(), &batch(keys.clone(), keys.clone())).await?;
        s.history().put_source(&s.head("main")?, &id, &root)?;
        s.edit(s.head("main")?, target.clone(), delete(keys)).await?;
        let key = s.edit(s.head("main")?, target.clone(), Edit::Append(batch(vec![0], vec![1]))).await?;
        let latest = s.history().snapshot(&key)?.nodes[&id].tables[""].root.clone().unwrap();
        assert_eq!(s.tables().row_ids(&latest.content, 1)?, [n as u64], "reissued a deleted permanent ID");
        commits.push(key);
    }
    let mut changed = Vec::new();
    let before = s.traffic().requests;
    s.compare(
        [&commits[0], &commits[1]],
        |_| Ok(()),
        |_, _, block, hashes| {
            if let Some(i) = block {
                assert_ne!(hashes[0], hashes[1]);
                changed.push(i);
            }
            Ok(())
        },
    )?;
    assert!(changed.contains(&1));
    assert_eq!(s.traffic().requests, before);
    Ok(())
}

#[tokio::test]
async fn deleting_the_same_suffix_preserves_the_surviving_membership() -> Result<()> {
    let (_dir, s) = store();
    let id = LineageId("source".into());
    let target = TargetPort { node: id.clone(), port: None };
    let one = s.tables().ingest(&id, &schema(), &batch(vec![0], vec![0])).await?;
    let mut prior = None;
    for n in [2, 3] {
        let keys = (0..n).collect::<Vec<_>>();
        let root = s.tables().ingest(&id, &schema(), &batch(keys.clone(), keys.clone())).await?;
        s.history().put_source(&s.head("main")?, &id, &root)?;
        let edit = async |change| {
            let commit = s.edit(s.head("main")?, target.clone(), change).await?;
            Ok::<_, tl_core::Error>(
                s.history().snapshot(&commit)?.nodes[&id].tables[""].root.clone().unwrap(),
            )
        };
        let single = edit(delete(keys[1..].to_vec())).await?;
        assert_eq!(single.columns, one.columns);
        assert_eq!(single.domain, one.domain, "a surviving contiguous range changed identity");
        assert_ne!(single.content, one.content);
        edit(Edit::Append(batch(vec![7], vec![8]))).await?;
        let root = edit(delete(vec![7])).await?;
        assert_eq!(s.tables().row_ids(&root.content, 0)?, [0]);
        assert!(s.tables().row_ids(&root.content, 1)?.is_empty());
        if let Some(first) = prior.replace(root.clone()) {
            assert_eq!(first.domain, root.domain, "removed IDs leaked into live membership");
            assert_eq!(first.columns, root.columns);
            assert_ne!(first.content, root.content);
        }
    }
    Ok(())
}

#[tokio::test]
async fn a_displaced_table_index_cannot_redirect_a_read_or_an_edit() -> Result<()> {
    for case in ["blocks", "keys", "membership", "columns", "next_id"] {
        let (dir, s) = store();
        let id = LineageId("test".into());
        let target = TargetPort { node: id.clone(), port: None };
        let root = s.tables().ingest(&id, &schema(), &batch(vec![1, 2], vec![5, 6])).await?;
        let other = s.tables().ingest(&id, &schema(), &batch(vec![3], vec![99])).await?;
        let commit = s.history().put_source(&s.head("main")?, &id, &root)?;
        drop(s);
        let db = dir.path().join("catalog");
        {
            let conn = rusqlite::Connection::open(db.join("catalog.sqlite")).unwrap();
            let load = |key: &str| {
                let raw: Vec<u8> =
                    conn.query_row("SELECT body FROM tables WHERE id=?1", [key], |r| r.get(0)).unwrap();
                serde_json::from_slice::<serde_json::Value>(&raw).unwrap()
            };
            let mut table = load(&root.content);
            let donor = load(&other.content);
            assert_ne!(table[case], donor[case]);
            table[case] = donor[case].clone();
            let value = serde_json::to_vec(&table).unwrap();
            assert_eq!(
                conn.execute("UPDATE tables SET body=?1 WHERE id=?2", rusqlite::params![value, root.content])
                    .unwrap(),
                1
            );
        }
        let (objects, _) = Local::open(dir.path().join("objects"), 4, 128 << 20)?;
        let reopened = Store::open(&db, objects)?;
        assert!(
            matches!(records(&reopened, &root).await, Err(tl_core::Error::PlanStale)),
            "read accepted stale {case}"
        );
        let changed =
            reopened.edit(reopened.head("main")?, target, Edit::Append(batch(vec![7], vec![8]))).await;
        assert!(matches!(changed, Err(tl_core::Error::PlanStale)), "edit accepted stale {case}");
        let repeated = reopened.tables().ingest(&id, &schema(), &batch(vec![1, 2], vec![5, 6])).await;
        assert!(matches!(repeated, Err(tl_core::Error::PlanStale)), "ingest certified stale {case}");
        assert_eq!(reopened.head("main")?.expected, Some(commit));
        assert_eq!(reopened.traffic().requests, 0);
        assert_eq!(records(&reopened, &other).await?, [(3, 99)]);
    }
    Ok(())
}

#[tokio::test]
async fn physical_blob_layout_is_verified_before_binding_a_read() -> Result<()> {
    use arrow_array::{ArrayRef, BinaryArray};
    use std::sync::Arc;
    use tl_graph::{Field, TypeSpec};

    let (dir, s) = store();
    let id = LineageId("clips".into());
    let schema = vec![Field::new("clip", TypeSpec::Blob)];
    let clips = BinaryArray::from_iter_values([b"sound", b"track"]);
    let input = RecordBatch::try_from_iter([("clip", Arc::new(clips) as ArrayRef)]).unwrap();
    let root = s.tables().ingest(&id, &schema, &input).await?;
    s.history().put_source(&s.head("main")?, &id, &root)?;
    let selection = tl_core::Set::from([id.clone()]);
    let available = s.history().read_tables(&s.history().read_branch("main")?, &selection)?;
    assert_eq!(available[&(id, String::new())].inline_rows, tl_core::Map::from([(0, 2)]));
    drop(s);
    let db = dir.path().join("catalog");
    {
        let c = rusqlite::Connection::open(db.join("catalog.sqlite")).unwrap();
        let data: Vec<u8> =
            c.query_row("SELECT body FROM tables WHERE id=?1", [&root.content], |r| r.get(0)).unwrap();
        let mut table: serde_json::Value = serde_json::from_slice(&data).unwrap();
        assert_eq!(table["inline_rows"]["0"], 2);
        // A plausible but unrelated layout would bind a different Arrow type.
        table["inline_rows"]["0"] = 1.into();
        let changed = serde_json::to_vec(&table).unwrap();
        assert_eq!(
            c.execute("UPDATE tables SET body=?1 WHERE id=?2", rusqlite::params![changed, root.content])
                .unwrap(),
            1
        );
    }
    let (objects, _) = Local::open(dir.path().join("objects"), 4, 128 << 20)?;
    let reopened = Store::open(db, objects)?;
    let snapshot = reopened.history().read_branch("main")?;
    assert!(
        matches!(reopened.history().read_tables(&snapshot, &selection), Err(tl_core::Error::PlanStale)),
        "trusted an altered layout"
    );
    assert_eq!(reopened.traffic().requests, 0);
    Ok(())
}

fn with_positions() -> tl_graph::Schema {
    let mut fields = schema();
    fields.push(tl_graph::Field::new("_pos", tl_graph::TypeSpec::Int));
    fields.push(tl_graph::Field::new("_id", tl_graph::TypeSpec::Str));
    fields
}

#[tokio::test]
async fn metadata_scan_uses_the_stored_namespace_and_survivor_positions() -> Result<()> {
    let (_dir, mut s) = store();
    let data = batch(vec![0, 1, 2, 3], vec![7, 12, 8, 9]);
    let node = LineageId("parent".into());
    let initial = s.tables().ingest(&node, &schema(), &data).await?;
    let unrelated = s.tables().ingest(&LineageId("other".into()), &schema(), &data).await?;
    s.history().put_source(&s.head("main")?, &node, &initial)?;
    let target = TargetPort { node: node.clone(), port: None };
    let commit = s.edit(s.head("main")?, target, delete(vec![1])).await?;
    let parent = s.history().snapshot(&commit)?.nodes[&node].tables[""].root.clone().unwrap();
    let child = s.tables().aligned(&parent, &schema(), &batch(vec![10, 11, 12], vec![33, 72, 81])).await?;
    let fields = with_positions();
    let project = |root: &TableRoot, columns: &[usize]| {
        s.scan(Scan { root: &root.content, schema: &fields, projection: columns })
    };
    let before = s.traffic();
    let fresh = project(&initial, &[3]).try_next().await?.unwrap();
    let other = project(&unrelated, &[3]).try_next().await?.unwrap();
    let surviving = project(&parent, &[3, 2]).try_next().await?.unwrap();
    assert_eq!(s.traffic().requests, before.requests);
    let ids = fresh.column(0).as_string::<i32>();
    assert_ne!(ids, other.column(0).as_string::<i32>());
    for (i, p) in [0, 2, 3].into_iter().enumerate() {
        let id = ids.value(p);
        assert!(id.len() == 32 && id.bytes().all(|c| c.is_ascii_hexdigit()));
        assert_eq!(surviving.column(0).as_string::<i32>().value(i), id);
    }
    assert_eq!(surviving.column(1).as_primitive::<Int64Type>().values(), &[0, 2, 3]);
    let one = project(&child, &[1]).try_next().await?.unwrap();
    let prior = s.traffic();
    let mixed = project(&child, &[2, 1, 3]).try_next().await?.unwrap();
    let after = s.traffic();
    assert_eq!(mixed.column(0), surviving.column(1));
    assert_eq!(mixed.column(1), one.column(0));
    assert_eq!(mixed.column(2), surviving.column(0));
    assert_eq!(after.requests - prior.requests, 1);
    assert_eq!(after.bytes_read - prior.bytes_read, prior.bytes_read - before.bytes_read);
    let mut stream = project(&parent, &[2, 3]);
    s.revoke()?;
    assert!(matches!(stream.try_next().await, Err(tl_core::Error::PlanStale)));
    assert_eq!(s.traffic().requests, after.requests);
    Ok(())
}

#[tokio::test]
async fn malformed_metadata_suffix_and_out_of_bounds_indexes_are_rejected() -> Result<()> {
    let (_dir, s) = store();
    let root = s.tables().ingest(&LineageId("parent".into()), &schema(), &batch(vec![0], vec![8])).await?;
    let mut wrong = with_positions();
    wrong[3].name = "_job".into();
    let mut keyed = with_positions();
    keyed[2].key = true;
    let mut wrong_type = with_positions();
    wrong_type[2].ty = tl_graph::TypeSpec::Float;
    let before = s.traffic();
    for (fields, projection) in
        [(wrong, 3), (keyed, 2), (wrong_type, 2), (schema(), 2), (with_positions(), 4)]
    {
        let mut scan = s.scan(Scan { root: &root.content, schema: &fields, projection: &[projection] });
        assert!(scan.try_next().await.is_err());
    }
    assert_eq!(s.traffic().requests, before.requests);
    Ok(())
}

#[tokio::test]
async fn an_id_survives_deleting_a_later_appended_block() -> Result<()> {
    // Regression: deleting the only row of an appended block left an empty
    // block that hid earlier rows from `_id` lookups.
    let (_dir, s) = store();
    let node = LineageId("records".into());
    let target = TargetPort { node: node.clone(), port: None };
    let initial = s.tables().ingest(&node, &schema(), &batch(vec![3, 5, 6], vec![3, 5, 6])).await?;
    s.history().put_source(&s.head("main")?, &node, &initial)?;
    let edit = async |change| {
        let commit = s.edit(s.head("main")?, target.clone(), change).await?;
        Ok::<_, tl_core::Error>(s.history().snapshot(&commit)?.nodes[&node].tables[""].root.clone().unwrap())
    };
    let fields = with_positions();
    let id_of = async |root: &TableRoot, row: usize| -> Result<String> {
        let page = s.scan(Scan { root: &root.content, schema: &fields, projection: &[3] }).try_next().await?;
        Ok(page.unwrap().column(0).as_string::<i32>().value(row).to_owned())
    };
    let id = id_of(&initial, 2).await?;
    edit(Edit::Append(batch(vec![99], vec![1]))).await?;
    let root = edit(delete(vec![99])).await?;
    assert_eq!(id_of(&root, 2).await?, id, "a surviving row kept its _id");
    let input = RecordBatch::try_from_iter([
        ("id", std::sync::Arc::new(arrow_array::Int64Array::from(vec![6])) as arrow_array::ArrayRef),
        ("v", std::sync::Arc::new(arrow_array::Int64Array::from(vec![31])) as _),
        ("_id", std::sync::Arc::new(arrow_array::StringArray::from(vec![id.as_str()])) as _),
    ])
    .unwrap();
    let root = edit(Edit::ById { delete: false, input }).await?;
    assert_eq!(records(&s, &root).await?, [(3, 3), (5, 5), (6, 31)]);
    Ok(())
}
