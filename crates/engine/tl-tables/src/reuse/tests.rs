use super::*;

#[test]
fn segments_from_before_operations_were_named_can_be_read() {
    #[derive(Serialize)]
    struct OldSegment {
        object: Extent,
        #[serde(serialize_with = "as_bytes")]
        filter: Vec<u8>,
        fences: Vec<Fence>,
    }
    #[derive(Serialize)]
    struct OldPage {
        extents: Vec<Extent>,
        entries: Vec<(RawHash, u32, u64)>,
    }
    let old = OldSegment { object: Extent::default(), filter: vec![1], fences: Vec::new() };
    let segment: Segment = decode(&encode(&old).unwrap()).unwrap();
    let old = OldPage { extents: vec![Extent::default()], entries: vec![([1; 32], 0, 7)] };
    let page: Page = decode(&encode(&old).unwrap()).unwrap();
    assert_eq!((page.entries, segment.op_hash(&Page::default(), 0)), (old.entries, None));
    assert_eq!((segment.filter, page.extent_ops), (vec![1], Vec::new()));
}
