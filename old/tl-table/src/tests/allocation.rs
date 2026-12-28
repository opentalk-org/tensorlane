use crate::{
    identity,
    table::{Table, *},
    tables::tables,
};
use arrow_array::{ArrayRef, Int64Array};
use std::sync::Arc;
use tl_graph::{Field, TypeSpec};
use tl_owner::Owner;
use tl_storage::Local;

#[tokio::test]
async fn exhausted_ids_fail_before_persisting() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let (objects, _) = Local::open(dir.path().join("objects"), 4, 128 << 20)?;
    let store = Owner::create(dir.path().join("catalog"), objects)?;
    let fields = vec![Field::new("x", TypeSpec::Int)];
    let mut t = Table::new(&LineageId("source".into()), &fields)?;
    t.next_id = u64::MAX - 1;
    let batch =
        RecordBatch::try_from_iter([("x", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef)]).unwrap();
    let before = store.traffic();
    let result = tables(&store).append_blocks(&mut t, &batch).await;
    assert!(
        matches!(result, Err(Error::Definition(msg)) if msg.contains("row ID")),
        "row ID exhaustion accepted"
    );
    assert_eq!(store.traffic().requests, before.requests);
    assert_eq!(t.next_id, u64::MAX - 1);
    tables(&store).append_blocks(&mut t, &batch.slice(0, 1)).await?;
    assert_eq!(t.next_id, u64::MAX);
    Ok(())
}

#[tokio::test]
async fn tuple_order_and_port_identities_are_separate() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let (objects, _) = Local::open(dir.path().join("objects"), 4, 128 << 20)?;
    let store = Owner::create(dir.path().join("catalog"), objects)?;
    let fields = vec![Field::new("x", TypeSpec::Int)];
    let namespace = LineageId("pairs".into());
    let batch =
        RecordBatch::try_from_iter([("x", Arc::new(Int64Array::from(vec![0, 0])) as ArrayRef)]).unwrap();
    let mut left = Table::new(&namespace, &fields)?;
    tables(&store).append_blocks(&mut left, &batch).await?;
    let mut right = left.clone();
    for (table, keys) in [(&mut left, [1, 2]), (&mut right, [2, 1])] {
        let mut children = identity::Children::new(&namespace);
        for key in keys {
            children.append(&store, b"parent", &[key])?;
        }
        store.write(|tx, _| children.finish(tx, table))?;
    }
    let before = store.traffic();
    let ranges = "parent offsets".to_string();
    let joined = left.tuple_domain(&ranges);
    assert_eq!(joined, right.tuple_domain(&ranges));
    assert_ne!(joined, left.tuple_domain(&"different offsets".into()));
    for table in [&mut left, &mut right] {
        table.identify(Some(&joined))?;
        store.write(|tx, _| table.save_root(tx))?;
    }
    assert_eq!(left.root.domain, right.root.domain);
    assert_eq!(left.root.columns, right.root.columns);
    assert_ne!(left.root.content, right.root.content, "equal values must not alias keyed IDs");
    store.read(|tx, _| {
        let a = Table::open(tx, &left.root.content)?;
        let b = Table::open(tx, &right.root.content)?;
        assert_eq!(a.inspected_id(tx, 0)?, b.inspected_id(tx, 1)?);
        assert_ne!(a.inspected_id(tx, 0)?, b.inspected_id(tx, 0)?);
        Ok(())
    })?;
    for column in [None, Some(0)] {
        let input = tl_graph::InputRef { node: namespace.clone(), port: Some("left".into()), column };
        let version = |root: &TableRoot| {
            tl_catalog::Projection::fingerprint(
                &namespace,
                false,
                [("row", &input, false)].into_iter(),
                |_, _, _| Some(tl_catalog::Projection { snapshot: "s", root: Some(root), ready: None }),
                None,
            )
        };
        assert_ne!(version(&left.root)?, version(&right.root)?, "projection lost reordered IDs");
    }
    assert_ne!(left.root.row_ids, right.root.row_ids);
    // The full proof commits to every named leg in order, even when
    // the tuple positions and the payload columns are identical.
    let proof = |tables: &[&Table]| {
        let ports = tables.iter().enumerate().map(|(i, t)| (i.to_string(), t.root.clone())).collect();
        crate::coverage::table_coverage(1, &ports).map(|p| p.root)
    };
    let pair = proof(&[&left, &right])?;
    assert_ne!(pair, proof(&[&right, &left])?);
    assert_ne!(pair, proof(&[&left, &left, &right])?);
    assert_ne!(pair, proof(&[&left, &left])?);
    for (slot, rule) in [
        ("row", tl_catalog::ParentCoverage::Rows { aligned: true }),
        ("$in0", tl_catalog::ParentCoverage::Projection),
    ] {
        let input = tl_graph::InputRef { node: namespace.clone(), port: Some("left".into()), column: None };
        let ports = Map::from([(String::new(), left.root.clone())]);
        let proof = tl_catalog::Completion {
            coverage: crate::coverage::table_coverage(2, &ports)?,
            ports,
            ..Default::default()
        };
        let matches =
            |parent: &Table| rule.matches(&proof, [(slot, &input)].into_iter(), |_, _| Some(&parent.root));
        assert!(matches(&left));
        assert!(!matches(&right), "{slot} accepted the other leg's IDs");
    }
    right.root.rows -= 1;
    assert_ne!(pair, proof(&[&left, &right])?);
    assert!(matches!(store.write(|tx, _| right.save(tx, Some(&left.root))), Err(Error::Definition(_))));
    assert_eq!(store.traffic().requests, before.requests);
    Ok(())
}
