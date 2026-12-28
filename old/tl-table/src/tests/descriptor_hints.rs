//! A projected Blob descriptor must compare equal after a physical move.
use crate::{descriptors::refresh_descriptors, tables::tables};
use arrow_array::{
    Array, ArrayRef, BinaryArray, FixedSizeBinaryArray, Int64Array, RecordBatch,
    builder::{FixedSizeBinaryBuilder, ListBuilder},
    cast::AsArray,
};
use bytes::Bytes;
use futures::TryStreamExt;
use std::sync::Arc;
use tl_columns::Descriptors;
use tl_core::{Error, Result};
use tl_db::Relation;
use tl_graph::{Field, LineageId, TypeSpec};
use tl_owner::Owner;
use tl_pack::{ArtifactReader, Blob};
use tl_run::ArtifactId;
use tl_storage::Local;
use tl_work::Scan;

fn open() -> Result<(tempfile::TempDir, Owner<Local>)> {
    let dir = tempfile::tempdir().unwrap();
    let (objects, _) = Local::open(dir.path().join("objects"), 3, 32 << 20)?;
    let owner = Owner::create(dir.path().join("catalog"), objects)?;
    Ok((dir, owner))
}

async fn pack(owner: &Owner<Local>, count: usize) -> Result<Vec<[u8; 52]>> {
    let input: Vec<_> = (0..count).map(|i| Bytes::from(vec![i as u8; 65_537])).collect();
    let results = owner.blobs(&input).await?;
    let mut found = Vec::new();
    for (i, blob) in results.into_iter().enumerate() {
        let Blob::Descriptor(d) = blob else { panic!("expected reference") };
        assert_eq!(&d[..32], blake3::hash(&input[i]).as_bytes());
        assert_eq!(&d[40..44], &(65_537 * i as u32).to_le_bytes());
        assert_eq!(&d[44..52], &65_537u64.to_le_bytes());
        assert_ne!(&d[32..40], &[0; 8]);
        found.push(d);
    }
    Ok(found)
}

fn moved(mut current: [u8; 52]) -> [u8; 52] {
    current[32..44].fill(0);
    current
}

fn fixed(rows: impl IntoIterator<Item = [u8; 52]>) -> ArrayRef {
    Arc::new(FixedSizeBinaryArray::try_from_iter(rows.into_iter()).unwrap())
}

// The slice excludes two unknown descriptors. A third is hidden by a null list.
fn list(d: [u8; 52]) -> ArrayRef {
    let mut list = ListBuilder::new(FixedSizeBinaryBuilder::new(52));
    let unknown = [9u8; 52];
    list.values().append_value(unknown).unwrap();
    list.append(true);
    list.values().append_value(moved(d)).unwrap();
    list.values().append_null();
    list.values().append_value(d).unwrap();
    list.append(true);
    list.values().append_value(unknown).unwrap();
    list.append(false);
    list.append(true);
    list.values().append_value(unknown).unwrap();
    list.append(true);
    Arc::new(list.finish().slice(1, 3))
}

fn check_lookup(owner: &Owner<Local>, cols: &mut [ArrayRef], queries: u64) -> Result<u64> {
    let before = owner.stats();
    let traffic = owner.traffic();
    refresh_descriptors(owner, cols)?;
    let after = owner.stats();
    assert_eq!(owner.traffic().requests, traffic.requests);
    assert_eq!(before.writes, after.writes);
    assert_eq!(before.bytes_written, after.bytes_written);
    let bytes = after.bytes_read - before.bytes_read;
    let q = after.queries - before.queries;
    let tx = after.transactions - before.transactions;
    assert_eq!(q, queries);
    assert_eq!(tx, u64::from(queries > 0));
    if queries == 0 {
        assert_eq!(bytes, 0);
    }
    Ok(bytes)
}

#[tokio::test]
async fn only_visible_items_of_nullable_list_slices_resolve() -> Result<()> {
    let (_dir, owner) = open()?;
    let d = pack(&owner, 2).await?[1];
    let input = list(d);
    let original = input.as_list::<i32>();
    assert_eq!(original.value_offsets(), &[1, 4, 5, 5]);
    let mut cols = [input.clone()];
    check_lookup(&owner, &mut cols, 2).expect("no reads of invisible descriptors");
    let actual = cols[0].as_list::<i32>();
    assert_eq!(actual.value_offsets(), original.value_offsets());
    assert_eq!(actual.nulls(), original.nulls());
    let values = actual.values().as_fixed_size_binary();
    assert_eq!(values.nulls(), original.values().nulls());
    assert_eq!(values.value(1), &d, "stale visible descriptor");
    assert_eq!(values.value(3), &d);
    for i in [0, 4, 5] {
        assert_eq!(values.value(i), &[9u8; 52]);
    }
    assert!(values.is_null(2));
    assert!(actual.is_null(1));
    assert_eq!(original.values().as_fixed_size_binary().value(1), &moved(d));
    let original_id = Descriptors::from(&input).unwrap().column();
    assert_eq!(original_id, Descriptors::from(&cols[0]).unwrap().column());
    let same = cols[0].clone();
    check_lookup(&owner, &mut cols, 2)?;
    assert!(Arc::ptr_eq(&same, &cols[0]), "copied current descriptor");
    Ok(())
}

#[tokio::test]
async fn current_hints_keep_buffers_and_share_one_batched_lookup() -> Result<()> {
    let (_dir, owner) = open()?;
    let descriptors = pack(&owner, 128).await?;
    let d = descriptors[1];
    let plain: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
    let inline: ArrayRef = Arc::new(BinaryArray::from_iter_values([d, moved(d)]));
    let none: ArrayRef = Arc::new(FixedSizeBinaryArray::new_null(52, 4));
    let hidden = list(d).slice(1, 2);
    let initial = [plain, inline, none, hidden];
    let mut no_refs = initial.clone();
    check_lookup(&owner, &mut no_refs, 0)?;
    assert!(no_refs.iter().zip(&initial).all(|(a, b)| Arc::ptr_eq(a, b)));
    let mut single_lookup_bytes = 0;
    for n in [1, 2048, 4096, 4097] {
        let input = fixed(std::iter::repeat_n(d, n));
        let mut cols =
            if n == 4096 { vec![input.slice(0, 2048), input.slice(2048, 2048)] } else { vec![input] };
        let before = cols.clone();
        let size = check_lookup(&owner, &mut cols, if n > 4096 { 3 } else { 2 })?;
        if n == 1 {
            single_lookup_bytes = size;
        }
        if n <= 4096 {
            assert_eq!(size, single_lookup_bytes);
        }
        assert!(cols.iter().zip(before).all(|(a, b)| Arc::ptr_eq(a, &b)));
    }
    let mut stale = [fixed(descriptors.iter().copied().map(moved))];
    check_lookup(&owner, &mut stale, 2)?;
    for (i, d) in descriptors.iter().enumerate() {
        assert_eq!(stale[0].as_fixed_size_binary().value(i), d, "incorrect location at slot {i}");
    }
    Ok(())
}

#[tokio::test]
async fn failed_checks_withhold_every_column() -> Result<()> {
    let (_dir, mut owner) = open()?;
    let d = pack(&owner, 2).await?[1];
    let mut wrong_len = d;
    wrong_len[44] ^= 1;
    let requests = owner.traffic().requests;
    for (bad, missing) in [(wrong_len, false), ([9u8; 52], true)] {
        let old = [fixed(std::iter::repeat_n(moved(d), 4096)), fixed([bad])];
        let mut cols = old.clone();
        let error = refresh_descriptors(&owner, &mut cols).unwrap_err();
        if missing {
            assert!(matches!(error, Error::VersionGone(_)));
        } else {
            assert!(matches!(error, Error::PlanStale));
        }
        assert!(cols.iter().zip(old).all(|(a, b)| Arc::ptr_eq(a, &b)), "published a prefix");
    }
    let mut current = [fixed([d])];
    let old = owner.clone();
    owner.revoke()?;
    assert_eq!(refresh_descriptors(&old, &mut current), Err(Error::PlanStale));
    let key = blake3::hash(&vec![1u8; 65_537]).to_hex().to_string();
    owner.write(|tx, _| {
        let mut loc = tx.get::<serde_json::Value>(Relation::Location, &key)?.unwrap();
        loc["generation"] = 2.into();
        tx.put(Relation::Location, &key, &loc)
    })?;
    assert_eq!(refresh_descriptors(&owner, &mut current), Err(Error::PlanStale));
    assert_eq!(owner.traffic().requests, requests);
    Ok(())
}

#[tokio::test]
async fn projection_updates_lists_and_scalars_in_one_read() -> Result<()> {
    let (_dir, owner) = open()?;
    let descriptors = pack(&owner, 2).await?;
    let input = list(descriptors[1]);
    let scalar = fixed([moved(descriptors[0]), descriptors[1], moved(descriptors[1])]);
    let batch = RecordBatch::try_from_iter([("files", input), ("clip", scalar)]).unwrap();
    let items = TypeSpec::Nullable(Box::new(TypeSpec::Blob));
    let list_type = TypeSpec::Nullable(Box::new(TypeSpec::List(Box::new(items))));
    let fields = vec![Field::new("files", list_type), Field::new("clip", TypeSpec::Blob)];
    let root = tables(&owner).ingest(&LineageId("probe".into()), &fields, &batch).await?;
    // Measure storage reads, not this process's recent writes.
    owner.payloads().recent().clear();
    let before = owner.traffic();
    let db = owner.stats();
    let scan = tables(&owner).scan(Scan { root: &root.content, projection: &[0, 1], schema: &fields });
    let results = scan.try_collect::<Vec<_>>().await?;
    assert_eq!(results.len(), 1);
    let first = results[0].column(0).as_list::<i32>();
    assert!(first.is_null(1));
    let first_row = first.value(0);
    let items = first_row.as_fixed_size_binary();
    assert_eq!(items.value(0), &descriptors[1], "projected stale list");
    assert!(items.is_null(1));
    assert_eq!(items.value(2), &descriptors[1]);
    let second = results[0].column(1).as_fixed_size_binary();
    for (i, d) in [descriptors[0], descriptors[1], descriptors[1]].iter().enumerate() {
        assert_eq!(second.value(i), d, "projected stale scalar");
    }
    let after = owner.traffic();
    let stats = owner.stats();
    let bytes = after.bytes_read - before.bytes_read;
    assert_eq!(after.requests - before.requests, 1);
    assert_eq!(after.gets - before.gets, 1);
    assert!((1..65_537).contains(&bytes));
    assert_eq!(stats.writes, db.writes);
    Ok(())
}

#[tokio::test]
async fn restarted_scan_uses_moved_generation() -> Result<()> {
    let (dir, owner) = open()?;
    let descriptors = pack(&owner, 2).await?;
    let input = fixed([descriptors[0], descriptors[1], descriptors[0]]);
    let batch = RecordBatch::try_from_iter([("clip", input)]).unwrap();
    let schema = vec![Field::new("clip", TypeSpec::Blob)];
    let root = tables(&owner).ingest(&LineageId("probe".into()), &schema, &batch).await?;
    // Move A and B into a new pack in reverse order. Both offsets must change.
    let replacements: Vec<_> = (0..2u8)
        .rev()
        .map(|n| {
            let bytes = Bytes::from(vec![n; 65_537]);
            let key = ArtifactId(blake3::hash(&bytes).to_hex().to_string());
            (key, bytes)
        })
        .collect();
    owner.upload("blobs/packs", &replacements, true).await?;
    drop(owner);
    // Independently inspect the stopped catalog before each reopen.
    let db = || rusqlite::Connection::open(dir.path().join("catalog/catalog.sqlite")).unwrap();
    let location = |i: usize| {
        let id = &replacements[1 - i].0.0;
        let bytes: Vec<u8> =
            db().query_row("SELECT body FROM locations WHERE id=?1", [id], |r| r.get(0)).unwrap();
        serde_json::from_slice::<serde_json::Value>(&bytes).unwrap()
    };
    let mut current = descriptors.clone();
    for (i, d) in current.iter_mut().enumerate() {
        let loc = location(i);
        assert_eq!(loc["generation"], 2);
        let hint = loc["hint"].as_u64().unwrap();
        assert_ne!(hint, u64::from_le_bytes(descriptors[i][32..40].try_into().unwrap()));
        assert_eq!(loc["offset"], (1 - i) * 65_537);
        d[32..40].copy_from_slice(&hint.to_le_bytes());
        d[40..44].copy_from_slice(&(((1 - i) * 65_537) as u32).to_le_bytes());
    }
    for broken in [false, true] {
        if broken {
            let mut loc = location(1);
            loc.as_object_mut().unwrap().remove("blob_binding");
            let body = serde_json::to_vec(&loc).unwrap();
            assert_eq!(
                db().execute("UPDATE locations SET body=?1 WHERE id=?2", (body, &replacements[0].0.0))
                    .unwrap(),
                1
            );
        }
        let (objects, _) = Local::open(dir.path().join("objects"), 3, 32 << 20)?;
        let owner = Owner::open(dir.path().join("catalog"), objects)?;
        let before = owner.stats();
        let scan = tables(&owner).scan(Scan { root: &root.content, projection: &[0], schema: &schema });
        let results = scan.try_collect::<Vec<_>>().await;
        let traffic = owner.traffic();
        assert_eq!((traffic.gets, traffic.requests), (1, 1));
        assert!((1..65_537).contains(&traffic.bytes_read));
        assert_eq!(owner.stats().writes, before.writes);
        if broken {
            assert!(matches!(results, Err(Error::VersionGone(msg)) if msg.contains("binding")));
        } else {
            let rows = results?;
            assert_eq!(rows.len(), 1);
            let result = rows[0].column(0).as_fixed_size_binary();
            assert_eq!(result.len(), 3);
            for (i, expected) in [current[0], current[1], current[0]].iter().enumerate() {
                assert_eq!(result.value(i), expected, "returned generation 1 location");
            }
        }
    }
    Ok(())
}

fn objects(visible: [u8; 52], hidden: [u8; 52]) -> ArrayRef {
    use arrow_array::StructArray;
    use arrow_schema::{DataType as D, Field};
    let binary = |data: [[u8; 52]; 2]| -> ArrayRef {
        Arc::new(arrow_array::FixedSizeBinaryArray::try_from_iter(data.into_iter()).unwrap())
    };
    let parts = ["left", "right"].map(|name| Field::new(name, D::FixedSizeBinary(52), false));
    let members = vec![binary([visible, hidden]), binary([visible, hidden])];
    let child = StructArray::new(parts.into_iter().collect(), members, Some(vec![true, false].into()));
    let list = arrow_array::ListArray::new(
        Arc::new(Field::new("item", child.data_type().clone(), true)),
        arrow_buffer::OffsetBuffer::from_lengths([2]),
        Arc::new(child),
        None,
    );
    Arc::new(list)
}

#[tokio::test]
async fn descriptor_hints_under_null_records_are_neither_published_nor_read() -> Result<()> {
    use tl_columns::{column_id, mark_changes};
    use tl_graph::Field as Logical;
    let dir = tempfile::tempdir().unwrap();
    let (objects_store, _) = tl_storage::Local::open(dir.path().join("objects"), 3, 32 << 20)?;
    let owner = Owner::create(dir.path().join("catalog"), objects_store)?;
    let blobs = owner.blobs(&[Bytes::from(vec![7; 65537])]).await?;
    let Blob::Descriptor(current) = &blobs[0] else { panic!("expected descriptor") };
    let mut stale = *current;
    stale[32..44].fill(0);
    let mut columns = [objects(stale, [9; 52])];
    let expected = objects(*current, [8; 52]);
    assert_eq!(column_id(&columns[0])?, column_id(&expected)?);
    let mut marks = [false];
    assert!(!mark_changes(&columns[0], &expected, &[0], &mut marks));
    let record = TypeSpec::Record(
        "Pair".into(),
        vec![Logical::new("left", TypeSpec::Blob), Logical::new("right", TypeSpec::Blob)],
    );
    let fields = vec![Logical::new("items", TypeSpec::List(Box::new(TypeSpec::Nullable(Box::new(record)))))];
    let batch = RecordBatch::try_from_iter([("items", columns[0].clone())]).unwrap();
    tables(&owner).ingest(&tl_graph::LineageId("pairs".into()), &fields, &batch).await?;
    let before = owner.stats();
    refresh_descriptors(&owner, &mut columns)?;
    assert_eq!(owner.stats().transactions - before.transactions, 1);
    let pairs = columns[0].as_list::<i32>().values().as_struct();
    for field in pairs.columns() {
        let values = field.as_fixed_size_binary();
        assert_eq!(values.value(0), current);
        assert_eq!(values.value(1), &[9; 52]);
    }
    let mut absent = [objects([5; 52], *current)];
    assert!(matches!(refresh_descriptors(&owner, &mut absent), Err(Error::VersionGone(_))));
    Ok(())
}
