//! How much memory a result takes on its way to a client.
use std::sync::Arc;

use arrow_array::types::Int32Type;
use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, DictionaryArray, FixedSizeListArray, Int32Array, NullArray,
    RecordBatch, StringArray,
};
use arrow_schema::Field;
use bytes::BytesMut;
use tl_core::Result;

use super::codec;
use super::rows::Reply;

const MIB: usize = 1 << 20;

fn batch(columns: impl IntoIterator<Item = ArrayRef>) -> RecordBatch {
    RecordBatch::try_from_iter(columns.into_iter().enumerate().map(|(i, column)| (i.to_string(), column)))
        .unwrap()
}

/// Write a result in pieces of 1 MiB. Returns the bytes of all, and the largest capacity on the way.
fn write(batches: &[RecordBatch], max_bytes: usize) -> (usize, usize, Result<()>) {
    let mut out = BytesMut::new();
    let mut reply = Reply::start(&mut out, batches, max_bytes as u64).unwrap();
    let (mut sent, mut peak) = (0, 0);
    loop {
        let more = reply.write(&mut out, MIB);
        peak = peak.max(out.capacity());
        sent += out.len();
        out.clear();
        match more {
            Ok(true) => {}
            Ok(false) => return (sent, peak, Ok(())),
            Err(error) => return (sent, peak, Err(error)),
        }
    }
}

fn refused(batch: RecordBatch, limit: usize) {
    assert!(batch.get_array_memory_size() < limit, "{}", batch.get_array_memory_size());
    let (sent, peak, result) = write(&[batch], limit);
    let error = result.unwrap_err().to_string();
    assert!(error.contains("byte budget exceeded"), "{error}");
    assert!(sent <= limit + 64 * 1024 && peak <= 2 * limit, "{sent} {peak}");
}

#[test]
fn a_wide_result_goes_out_in_pieces() {
    let flags: ArrayRef = Arc::new(BooleanArray::from(vec![true; 10_000]));
    let wide = batch(vec![flags; 100]);
    let (sent, peak, result) = write(&[wide.clone(), wide.clone()], 0);
    result.unwrap();
    assert!(sent > 15 * MIB && peak <= 3 * MIB, "{sent} {peak}");
    refused(wide, 4 * MIB);
}

#[test]
fn shared_values_count_each_time_that_they_are_written() {
    let long = "x".repeat(MIB);
    let values = Arc::new(StringArray::from(vec![&*long]));
    let shared: ArrayRef =
        Arc::new(DictionaryArray::<Int32Type>::new(Int32Array::from(vec![0; 1_000]), values));
    refused(batch([shared.clone()]), 4 * MIB);
    // All of them in one cell.
    let item = Arc::new(Field::new("item", shared.data_type().clone(), true));
    refused(batch([Arc::new(FixedSizeListArray::new(item, 1_000, shared, None)) as ArrayRef]), 4 * MIB);

    let bytes = BinaryArray::from_vec(vec![long.as_bytes()]);
    refused(batch([Arc::new(bytes) as ArrayRef]), MIB + 4096);
}

#[test]
fn nulls_of_every_kind_are_null() {
    let words: DictionaryArray<Int32Type> = [None, Some("a")].into_iter().collect();
    let batch = batch([Arc::new(words) as ArrayRef, Arc::new(NullArray::new(2)) as ArrayRef]);
    let mut out = BytesMut::new();
    let mut reply = Reply::start(&mut out, std::slice::from_ref(&batch), 0).unwrap();
    out.clear();
    assert!(!reply.write(&mut out, MIB).unwrap());
    let null = [0xff; 4];
    let first = [&b"D\0\0\0\x0e\0\x02"[..], &null, &null].concat();
    let second = [&b"D\0\0\0\x0f\0\x02\0\0\0\x01a"[..], &null].concat();
    assert!(out.starts_with(&[first, second].concat()), "{out:?}");
}

#[test]
fn a_frame_that_fails_leaves_nothing() {
    let mut out = BytesMut::from(&b"before"[..]);
    assert!(codec::columns(&mut out, [("a\0b", codec::TEXT)].into_iter()).is_err());
    assert_eq!(&out[..], b"before");
    codec::error(&mut out, "42601", "a\0b").unwrap();
    assert_eq!(out.iter().filter(|byte| **byte == 0).count(), 3 + 4 + 1, "{out:?}");
}
