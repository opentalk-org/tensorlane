//! Whole files: their row groups, codecs, blobs, damage and versions.
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef, BinaryArray, FixedSizeBinaryArray, Int64Array, RecordBatch, StringArray};
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use tl_core::Error;
use tl_graph::{Field, TypeSpec};

use crate::rig::*;
use crate::support;

#[tokio::test(flavor = "multi_thread")]
async fn declared_columns_of_all_row_groups_arrive_in_order() {
    let count = 10_000;
    let data = rows(
        vec![
            ("unread", Arc::new(StringArray::from_iter_values((0..count).map(|i| format!("text {i}"))))),
            (
                "note",
                Arc::new(StringArray::from_iter((0..count).map(|i| (i % 3 > 0).then(|| i.to_string())))),
            ),
            ("x", Arc::new(Int64Array::from_iter_values(0..count))),
        ],
        1_500,
    );
    let schema = vec![
        Field::new("x", TypeSpec::Int),
        Field::new("absent", nullable(TypeSpec::Float)),
        Field::new("note", nullable(TypeSpec::Str)),
    ];
    let page = read(&data, schema).await.unwrap();
    assert_eq!(
        page.schema().fields().iter().map(|f| f.name().as_str()).collect::<Vec<_>>(),
        ["x", "absent", "note"]
    );
    assert_eq!(numbers(page.column(0)), (0..count).map(Some).collect::<Vec<_>>());
    assert_eq!(page.column(1).null_count(), count as usize);
    let notes: Vec<_> =
        page.column(2).as_string::<i32>().iter().map(|note| note.map(str::to_owned)).collect();
    assert_eq!(notes, (0..count).map(|i| (i % 3 > 0).then(|| i.to_string())).collect::<Vec<_>>());
}

#[tokio::test(flavor = "multi_thread")]
async fn every_codec_can_be_read() {
    let zstd = Compression::ZSTD(ZstdLevel::default());
    for codec in [Compression::SNAPPY, Compression::GZIP(Default::default()), Compression::LZ4_RAW, zstd] {
        let column: ArrayRef = Arc::new(Int64Array::from_iter_values((0..5_000).map(|x| x % 7)));
        let batch = RecordBatch::try_from_iter([("value", column)]).unwrap();
        let data = encode(&batch, WriterProperties::builder().set_compression(codec).build());
        let page = read(&data, support::value()).await.unwrap();
        assert_eq!(page.column(0).as_ref(), batch.column(0).as_ref(), "{codec:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn blobs_of_every_size_go_to_the_store() {
    let (small, large) = (b"small".to_vec(), vec![7_u8; 100 << 10]);
    let values: Vec<Option<&[u8]>> = vec![Some(&small), None, Some(&large), Some(&small)];
    let data = rows(vec![("clip", Arc::new(BinaryArray::from(values)))], 2);
    let schema = vec![Field::new("clip", nullable(TypeSpec::Blob))];
    let Read { pages, report, .. } = read_with(&data, schema, 0, None).await.unwrap();
    let clips = pages[0].column(0).as_fixed_size_binary();
    assert_eq!((clips.len(), clips.is_null(1), report.blobs.len()), (4, true, 2));
    for (row, content) in [(0, &small), (2, &large), (3, &small)] {
        let descriptor = clips.value(row);
        assert_eq!(&descriptor[..32], tl_core::raw_hash(content));
        assert_eq!(descriptor[44..], (content.len() as u64).to_le_bytes());
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_damaged_file_is_an_error() {
    let column: ArrayRef = Arc::new(Int64Array::from_iter_values(0..1_000));
    let good = rows(vec![("value", column)], 100);
    let footer_len = u32::from_le_bytes(good[good.len() - 8..good.len() - 4].try_into().unwrap()) as usize;
    let mut long = good.clone();
    let end = long.len() - 8;
    long[end..end + 4].copy_from_slice(&u32::MAX.to_le_bytes());
    let mut footer = good.clone();
    footer[good.len() - 8 - footer_len..good.len() - 8].fill(0xff);
    let mut pages = good.clone();
    pages[4..good.len() - 8 - footer_len].fill(0xff);
    for damaged in [&b""[..], b"PAR1", b"{\"value\": 1}\n", &good[..good.len() - 1], &long, &footer, &pages] {
        let error = refusal(damaged, support::value()).await;
        assert!(error.contains("not a readable Parquet file"), "{error}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn another_version_is_never_read() {
    let file = |x: i64| rows(vec![("value", Arc::new(Int64Array::from(vec![x])) as ArrayRef)], 100);
    let error = read_with(&file(1), support::value(), 0, Some((0, &file(2)))).await;
    assert!(matches!(error.map(|read| read.pages), Err(Error::PlanStale)));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_file_that_changes_between_row_groups_is_stale() {
    let file = |first: u64| {
        let column: ArrayRef = Arc::new(Int64Array::from_iter_values((first..first + 300_000).map(noise)));
        rows(vec![("value", column)], 100_000)
    };
    let (old, new) = (file(0), file(1));
    assert!(old.len() > 2 << 20, "{} bytes", old.len());
    // The first read is the end of the file with the last row group, and each other one a row group.
    assert!(read_with(&old, support::value(), 0, Some((4, &new))).await.is_ok());
    for reads in [2, 3] {
        let stale = read_with(&old, support::value(), 0, Some((reads, &new))).await;
        assert!(matches!(stale.map(|read| read.pages), Err(Error::PlanStale)), "after {reads} reads");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_descriptor_in_a_file_is_only_content() {
    let mut forged = [7; 52];
    forged[44..].copy_from_slice(&1_u64.to_le_bytes());
    let column = FixedSizeBinaryArray::try_from_iter([forged].into_iter()).unwrap();
    let data = rows(vec![("clip", Arc::new(column))], 2);
    let Read { pages, report, .. } =
        read_with(&data, vec![Field::new("clip", TypeSpec::Blob)], 0, None).await.unwrap();
    let descriptor = pages[0].column(0).as_fixed_size_binary().value(0);
    assert_eq!(&descriptor[..32], tl_core::raw_hash(&forged));
    assert_eq!((&descriptor[44..], report.blobs.len()), (&52_u64.to_le_bytes()[..], 1));
}

#[tokio::test(flavor = "multi_thread")]
async fn places_of_columns_are_checked() {
    let column: ArrayRef = Arc::new(Int64Array::from_iter_values(0..1_000));
    let batch = RecordBatch::try_from_iter([("value", column)]).unwrap();
    let plain = encode(&batch, WriterProperties::builder().set_dictionary_enabled(false).build());
    // Spark, Hive and older Arrow versions write such places if there is no dictionary.
    for place in [0, 4, 1 << 40, -1] {
        let data = with_columns(&plain, |chunk| chunk.set_dictionary_page_offset(Some(place)));
        assert_eq!(
            read(&data, support::value()).await.unwrap().columns(),
            batch.columns(),
            "dictionary at {place}"
        );
    }
    // Sizes that only guide the decoder may be wrong.
    let wrong = with_columns(&plain, |chunk| {
        chunk.set_total_uncompressed_size(-1).set_unencoded_byte_array_data_bytes(Some(i64::MIN))
    });
    assert_eq!(read(&wrong, support::value()).await.unwrap().columns(), batch.columns());
    let len = plain.len() as i64;
    let damaged = [
        with_columns(&plain, |chunk| chunk.set_total_compressed_size(len - 4)),
        with_columns(&plain, |chunk| chunk.set_total_compressed_size(i64::MAX)),
        with_columns(&plain, |chunk| chunk.set_total_compressed_size(-1)),
        with_columns(&plain, |chunk| chunk.set_data_page_offset(len * 2)),
        with_columns(&plain, |chunk| chunk.set_data_page_offset(-4)),
    ];
    for data in damaged {
        let error = refusal(&data, support::value()).await;
        assert!(error.contains("a column has no valid place"), "{error}");
    }
}
