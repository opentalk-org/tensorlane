use super::*;
use crate::column_id;

const HINTS: [BlobHint; 5] = [
    BlobHint::Pending,
    BlobHint::Packed { origin_idx: 0, scope_idx: 0, offset: 0, pack_tag: 0 },
    BlobHint::Packed { origin_idx: 0x0201, scope_idx: 0x0403, offset: 0x0807_0605, pack_tag: 0x0a09 },
    BlobHint::Packed { origin_idx: u16::MAX, scope_idx: u16::MAX, offset: u32::MAX, pack_tag: u16::MAX },
    BlobHint::Standalone { origin_idx: 0x0201, scope_idx: 0x0403, generation: (1 << 48) - 1 },
];

#[test]
fn hints_round_trip_in_the_documented_layout() -> Result<()> {
    let original = blob_descriptor(b"payload");
    let mut descriptor = original;
    for hint in HINTS {
        write_blob_hint(&mut descriptor, hint)?;
        assert_eq!(read_blob_hint(&descriptor)?, hint);
        assert_eq!((&descriptor[..32], &descriptor[44..]), (&original[..32], &original[44..]));
    }
    assert_eq!(descriptor[32..44], [2, 0, 1, 2, 3, 4, 255, 255, 255, 255, 255, 255]);
    write_blob_hint(&mut descriptor, HINTS[2])?;
    assert_eq!(descriptor[32..44], [1, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10]);
    write_blob_hint(&mut descriptor, BlobHint::Pending)?;
    assert_eq!(descriptor, original);
    Ok(())
}

#[test]
fn malformed_hints_are_rejected_without_changing_the_descriptor() {
    for (at, value) in [(32, 3), (32, 4), (32, 0x81), (33, 1), (34, 1), (43, 1)] {
        let mut descriptor = blob_descriptor(b"payload");
        descriptor[at] = value;
        assert!(read_blob_hint(&descriptor).is_err(), "byte {at} = {value}");
    }
    let mut descriptor = blob_descriptor(b"payload");
    let wide = BlobHint::Standalone { origin_idx: 1, scope_idx: 1, generation: 1 << 48 };
    assert!(write_blob_hint(&mut descriptor, wide).is_err());
    let zero_gen = BlobHint::Standalone { origin_idx: 1, scope_idx: 1, generation: 0 };
    assert!(write_blob_hint(&mut descriptor, zero_gen).is_err());
    assert_eq!(descriptor, blob_descriptor(b"payload"));
    descriptor[32] = 2;
    assert!(read_blob_hint(&descriptor).is_err());
}

// Every container that can hold a descriptor ignores its location.
#[test]
fn identities_ignore_hints_and_keep_content_and_length() -> Result<()> {
    use arrow_array::{FixedSizeListArray, LargeListArray};
    use arrow_buffer::OffsetBuffer;
    use arrow_schema::{DataType, Field};
    let columns = |descriptor: [u8; 52]| -> [ArrayRef; 6] {
        let values = [descriptor, blob_descriptor(b"other")];
        let blobs: ArrayRef = Arc::new(FixedSizeBinaryArray::try_from_iter(values.into_iter()).unwrap());
        let item = Arc::new(Field::new("item", DataType::FixedSizeBinary(52), false));
        let list = ListArray::new(item.clone(), OffsetBuffer::from_lengths([2]), blobs.clone(), None);
        let large = LargeListArray::new(item.clone(), OffsetBuffer::from_lengths([2]), blobs.clone(), None);
        let pair = FixedSizeListArray::new(item.clone(), 2, blobs.clone(), None);
        let record: ArrayRef = Arc::new(StructArray::from(vec![(item, blobs.clone())]));
        let shot = Arc::new(Field::new("item", record.data_type().clone(), false));
        let records = ListArray::new(shot, OffsetBuffer::from_lengths([1, 1]), record.clone(), None);
        [blobs, Arc::new(list), Arc::new(large), Arc::new(pair), record, Arc::new(records)]
    };
    let ids = |descriptor| columns(descriptor).iter().map(column_id).collect::<Result<Vec<_>>>();
    let plain = blob_descriptor(b"payload");
    for hint in HINTS {
        let mut moved = plain;
        write_blob_hint(&mut moved, hint)?;
        assert_eq!(ids(moved)?, ids(plain)?, "{hint:?}");
        for (a, b) in columns(plain).iter().zip(columns(moved).iter()) {
            let mut changed = vec![false; a.len()];
            let pos: Vec<u64> = (0..a.len() as u64).collect();
            assert!(!crate::mark_changes(a, b, &pos, &mut changed), "{hint:?} {}", a.data_type());
        }
    }
    for at in [0, 31, 44, 51] {
        let mut changed = plain;
        changed[at] ^= 1;
        assert!(ids(changed)?.iter().zip(ids(plain)?).all(|(a, b)| *a != b), "byte {at}");
    }
    Ok(())
}
