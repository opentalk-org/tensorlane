//! What a file may take of the memory of its stage.
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray};
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::metadata::KeyValue;
use parquet::file::properties::{WriterProperties, WriterPropertiesBuilder};
use tl_graph::{Field, TypeSpec};

use crate::rig::*;
use crate::support;

const MIB: u64 = 1 << 20;

#[tokio::test(flavor = "multi_thread")]
async fn a_row_group_larger_than_the_memory_is_read_in_parts() {
    // Noise, so that the file is much larger than what the stage may keep.
    let count = 400_000_u64;
    let columns: Vec<(&str, ArrayRef)> = vec![
        ("a", Arc::new(Int64Array::from_iter_values((0..count).map(noise)))),
        ("b", Arc::new(Int64Array::from_iter_values((0..count).map(|i| noise(i + count))))),
    ];
    // A dictionary of noise would be a page that does not fit.
    let properties = WriterProperties::builder().set_dictionary_enabled(false).build();
    let data = encode(&RecordBatch::try_from_iter(columns).unwrap(), properties);
    let schema = vec![Field::new("b", TypeSpec::Int), Field::new("a", TypeSpec::Int)];
    let read = read_with(&data, schema, 1 << 20, None).await.unwrap();
    assert!(data.len() as u64 > 4 * read.reserved, "{} bytes", data.len());
    let mut next = 0;
    for page in &read.pages {
        let (b, a) = (page.column(0).as_primitive::<Int64Type>(), page.column(1).as_primitive::<Int64Type>());
        for row in 0..page.num_rows() {
            assert_eq!((a.value(row), b.value(row)), (noise(next), noise(next + count)), "row {next}");
            next += 1;
        }
    }
    assert_eq!((next, read.report.receipt.rows), (count, count));
}

/// Numbers in a single page.
fn one_page(numbers: impl Iterator<Item = i64>, properties: WriterPropertiesBuilder) -> Vec<u8> {
    let column: ArrayRef = Arc::new(Int64Array::from_iter_values(numbers));
    let properties = properties
        .set_dictionary_enabled(false)
        .set_data_page_size_limit(usize::MAX)
        .set_data_page_row_count_limit(usize::MAX)
        .set_write_batch_size(1 << 20);
    encode(&RecordBatch::try_from_iter([("value", column)]).unwrap(), properties.build())
}

#[tokio::test(flavor = "multi_thread")]
async fn parts_that_exceed_a_small_reservation_are_refused() {
    let note = KeyValue::new("note".into(), "n".repeat(MIB as usize));
    let footer = one_page(0..10, WriterProperties::builder().set_key_value_metadata(Some(vec![note])));
    let page = one_page((0..200_000).map(noise), WriterProperties::builder());
    // It is small until it is decoded.
    let zstd = Compression::ZSTD(ZstdLevel::default());
    let bomb = one_page((0..200_000).map(|_| 0), WriterProperties::builder().set_compression(zstd));
    assert!(bomb.len() < 10_000, "{} bytes", bomb.len());
    for (data, part) in [(footer, "the footer"), (page, "a decoded page"), (bomb, "a decoded page")] {
        let error = read_with(&data, support::value(), MIB, None).await.map(|read| read.pages).unwrap_err();
        let error = error.to_string();
        assert!(error.contains(part) && error.contains("reserve more"), "{error}");
        assert!(read_with(&data, support::value(), 0, None).await.is_ok(), "{part}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn values_that_the_file_hardly_stores_arrive_in_small_batches() {
    // A dictionary has the text once, and nothing says how large the rows are.
    let (count, text) = (1_000, "t".repeat(10_000));
    let column = StringArray::from_iter_values((0..count).map(|_| &text));
    let data = rows(vec![("text", Arc::new(column))], count);
    let data = with_columns(&data, |chunk| chunk.set_unencoded_byte_array_data_bytes(None));
    let read = read_with(&data, vec![Field::new("text", TypeSpec::Str)], 4 * MIB, None).await.unwrap();
    let texts = read.pages.iter().flat_map(|page| page.column(0).as_string::<i32>().iter());
    assert_eq!(texts.filter(|found| *found == Some(&text)).count(), count);

    // A null tensor is as large as any other.
    let data = rows(vec![("x", Arc::new(Int64Array::from_iter_values(0..100)))], 100);
    let schema =
        |width| vec![Field::new("x", TypeSpec::Int), Field::new("absent", nullable(tensor(&["f32", width])))];
    let read = read_with(&data, schema("16384"), 4 * MIB, None).await.unwrap();
    assert_eq!(read.pages.iter().map(|page| page.column(1).null_count()).sum::<usize>(), 100);
    let error = read_with(&data, schema("1048576"), 4 * MIB, None).await.map(|read| read.pages).unwrap_err();
    assert!(error.to_string().contains("one row takes"), "{error}");
}

#[test]
fn a_decoder_that_waits_needs_no_blocking_thread() {
    let columns: Vec<(&str, ArrayRef)> =
        vec![("value", Arc::new(Int64Array::from_iter_values((0..300_000).map(noise))))];
    let properties = WriterProperties::builder().set_dictionary_enabled(false).build();
    let data = encode(&RecordBatch::try_from_iter(columns).unwrap(), properties);
    // Reads of local files need the only one.
    let mut runtime = tokio::runtime::Builder::new_multi_thread();
    let runtime = runtime.worker_threads(2).max_blocking_threads(1).enable_all().build().unwrap();
    let read = runtime.block_on(read_with(&data, support::value(), MIB, None)).unwrap();
    assert_eq!(read.report.receipt.rows, 300_000);
}
