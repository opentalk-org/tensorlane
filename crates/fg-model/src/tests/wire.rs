use super::*;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use std::sync::Arc;

fn unhex(line: &str) -> Vec<u8> {
    let hex: String = line.split_whitespace().collect();
    let byte = |i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap();
    (0..hex.len()).step_by(2).map(byte).collect()
}

/// One golden line per frame kind and per message variant; batch-carrying messages get a batch.
#[test]
fn frames_and_messages_round_trip() {
    for line in include_str!("testdata/frames.hex").lines() {
        let bytes = unhex(line);
        let frame = Frame::decode(Buffer::from(bytes.clone())).unwrap();
        let len = Frame::payload_len(bytes[..HEAD].try_into().unwrap());
        assert_eq!((frame.encode(), len + HEAD), (bytes.clone(), bytes.len()));
    }
    let x: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), None]));
    let s: ArrayRef = Arc::new(StringArray::from(vec!["a", "b"]));
    let batch = RecordBatch::try_from_iter([("x", x), ("s", s)]).unwrap();
    let mut bodies = std::collections::BTreeSet::new();
    for meta in include_str!("testdata/messages.jsonl").lines() {
        let mut msg: Msg = serde_json::from_str(meta).unwrap();
        if let Some(slot) = msg.batch_mut() {
            *slot = batch.clone();
            bodies.insert(meta.split('"').nth(1).unwrap());
        }
        let bytes = msg.encode().unwrap();
        assert_eq!(&bytes[4..4 + meta.len()], meta.as_bytes());
        assert_eq!(Msg::decode(Buffer::from(bytes)).unwrap(), msg);
    }
    let want = "ActorCall Batch Call Checkpoint Ids Init Input Part Return Rows Yield";
    assert_eq!(bodies, want.split(' ').collect(), "the body variants of contracts.md §2.3");
    let bytes = Buffer::from(Msg::Batch(batch).encode().unwrap());
    let Msg::Batch(b) = Msg::decode(bytes.clone()).unwrap() else { panic!() };
    let values = b.column(0).to_data().buffers()[0].as_ptr();
    assert!(bytes.as_slice().as_ptr_range().contains(&values), "no copy");
    let no_batch = Buffer::from(b"\x07\0\0\0\"Batch\"".to_vec());
    assert!(Msg::decode(no_batch).is_err());
}
