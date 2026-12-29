//! One spool for fan-out, shuffles and cogroups.
use std::collections::BTreeMap;
use std::sync::Arc;

use tempfile::TempDir;
use tl_core::runtime;
use tl_mesh::{
    Credit, Overflow, PartitionSpool, PayloadRef, SpoolConfig, SpoolCursor, SpoolFrame, hash_partition,
};
use tl_storage::Storage;

use crate::support::{Cluster, bytes, soon};

const SIZE: usize = 1000;
const RAM: Credit = Credit { frames: 4, bytes: 4 * SIZE as u64 };

fn spool(partitions: u32, consumers: u32, overflow: Overflow) -> PartitionSpool {
    PartitionSpool::new(SpoolConfig { partitions, consumers, ram: RAM, overflow }).unwrap()
}

async fn push(spool: &PartitionSpool, count: u64) {
    push_sized(spool, count, SIZE).await;
}

async fn push_sized(spool: &PartitionSpool, count: u64, size: usize) {
    for seq in 0..count {
        let frame = SpoolFrame { seq, payload: bytes(seq, size), last: seq + 1 == count };
        soon(spool.push(0, frame)).await.unwrap();
    }
}

/// Read everything that is left, and confirm it.
async fn drain(cursor: &mut SpoolCursor) -> Vec<PayloadRef> {
    let mut payloads = Vec::new();
    while let Some(frame) = soon(cursor.next()).await.unwrap() {
        cursor.ack(frame.seq + 1).unwrap();
        payloads.push(frame.payload);
    }
    payloads
}

#[tokio::test]
async fn a_slow_branch_overflows_to_disk_while_the_fast_one_finishes() {
    let dir = TempDir::new().unwrap();
    let spool = spool(1, 2, Overflow::Local { dir: dir.path().into(), max_bytes: 1 << 20 });
    let (mut fast, mut slow) = (spool.cursor(0, 0, 0).unwrap(), spool.cursor(0, 1, 0).unwrap());
    let expected: Vec<_> = (0..40).map(|seq| bytes(seq, SIZE)).collect();
    let fast = tokio::spawn(async move { drain(&mut fast).await });
    push(&spool, 40).await;
    assert_eq!(soon(fast).await.unwrap(), expected, "the slow branch has not read anything");
    let (ram, spilled) = spool.usage();
    assert!(ram.frames <= RAM.frames && ram.bytes <= RAM.bytes && spilled >= 36 * SIZE as u64, "{ram:?}");
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 0, "overflow files have no name");
    assert_eq!(drain(&mut slow).await, expected);
    assert_eq!(spool.usage(), (Credit::default(), 0));
}

#[tokio::test]
async fn a_slow_branch_overflows_to_packs_and_gets_their_extents() {
    let cluster = Cluster::new();
    let storage: Arc<dyn Storage> = Arc::new(cluster.storage("a", None));
    let overflow = Overflow::Packs { storage: storage.clone(), scope: "main".into() };
    // Large enough for the extents, which stay in RAM.
    let (ram, size) = (Credit { frames: 4, bytes: 80_000 }, 20_000);
    let spool = PartitionSpool::new(SpoolConfig { partitions: 1, consumers: 2, ram, overflow }).unwrap();
    let (mut fast, mut slow) = (spool.cursor(0, 0, 0).unwrap(), spool.cursor(0, 1, 0).unwrap());
    let fast = tokio::spawn(async move { drain(&mut fast).await });
    push_sized(&spool, 40, size).await;
    assert_eq!(soon(fast).await.unwrap().len(), 40);
    let mut stored = 0;
    for (seq, payload) in drain(&mut slow).await.into_iter().enumerate() {
        let data = match payload {
            PayloadRef::Stored(extent) => {
                stored += 1;
                PayloadRef::Bytes(storage.read(&[extent]).await.unwrap().remove(0))
            }
            payload => payload,
        };
        assert_eq!(data, bytes(seq as u64, size));
    }
    assert!(stored >= 36, "{stored} payloads were stored");
}

#[tokio::test]
async fn producers_wait_when_ram_and_disk_are_full() {
    let dir = TempDir::new().unwrap();
    let spool = spool(1, 1, Overflow::Local { dir: dir.path().into(), max_bytes: 4 * SIZE as u64 });
    let producer = tokio::spawn({
        let spool = spool.clone();
        async move { push(&spool, 30).await }
    });
    let mut cursor = spool.cursor(0, 0, 0).unwrap();
    let mut seen = 0;
    while let Some(frame) = soon(cursor.next()).await.unwrap() {
        let (ram, spilled) = spool.usage();
        assert!(ram.bytes <= RAM.bytes && spilled <= 4 * SIZE as u64);
        assert_eq!(frame.payload, bytes(seen, SIZE));
        seen += 1;
        cursor.ack(seen).unwrap();
    }
    assert_eq!(seen, 30);
    producer.await.unwrap();
}

#[tokio::test]
async fn a_reduce_gets_every_key_in_one_partition_and_in_order() {
    let dir = TempDir::new().unwrap();
    let partitions = 4;
    let spool = spool(partitions, 1, Overflow::Local { dir: dir.path().into(), max_bytes: 1 << 20 });
    let readers: Vec<_> = (0..partitions)
        .map(|partition| {
            let mut cursor = spool.cursor(partition, 0, 0).unwrap();
            tokio::spawn(async move { drain(&mut cursor).await })
        })
        .collect();
    let mut next = vec![0; partitions as usize];
    for row in 0..500_u32 {
        let key = row % 50;
        let partition = hash_partition(&key.to_le_bytes(), partitions);
        let payload = PayloadRef::Bytes([key.to_le_bytes(), row.to_le_bytes()].concat().into());
        let seq = next[partition as usize];
        next[partition as usize] += 1;
        soon(spool.push(partition, SpoolFrame { seq, payload, last: false })).await.unwrap();
    }
    for (partition, &seq) in next.iter().enumerate() {
        let end = SpoolFrame { seq, payload: bytes(0, 0), last: true };
        soon(spool.push(partition as u32, end)).await.unwrap();
    }
    let mut groups: BTreeMap<u32, (u32, Vec<u32>)> = BTreeMap::new();
    for (partition, reader) in readers.into_iter().enumerate() {
        for payload in soon(reader).await.unwrap() {
            let PayloadRef::Bytes(data) = payload else { panic!("not bytes") };
            let Some((key, row)) = data.split_at_checked(4).filter(|(_, row)| row.len() == 4) else {
                continue;
            };
            let word = |bytes: &[u8]| u32::from_le_bytes(bytes.try_into().unwrap());
            let group = groups.entry(word(key)).or_insert((partition as u32, Vec::new()));
            assert_eq!(group.0, partition as u32, "one key in two partitions");
            group.1.push(word(row));
        }
    }
    for key in 0..50 {
        assert_eq!(groups[&key].1, (0..10).map(|i| key + 50 * i).collect::<Vec<_>>());
    }
}

#[tokio::test]
async fn the_sides_of_a_cogroup_do_not_wait_for_each_other() {
    let dir = TempDir::new().unwrap();
    let sides: Vec<_> =
        (0..3).map(|_| spool(2, 1, Overflow::Local { dir: dir.path().into(), max_bytes: 1 << 20 })).collect();
    let mut cursors: Vec<_> = sides.iter().map(|side| side.cursor(0, 0, 0).unwrap()).collect();
    // The first side has no data yet. The others deliver all they have.
    push(&sides[1], 10).await;
    push(&sides[2], 20).await;
    assert_eq!(drain(&mut cursors[2]).await.len(), 20);
    assert_eq!(drain(&mut cursors[1]).await.len(), 10);
    push(&sides[0], 1).await;
    assert_eq!(drain(&mut cursors[0]).await.len(), 1);
}

#[tokio::test]
async fn a_new_cursor_continues_with_everything_unconfirmed() {
    let dir = TempDir::new().unwrap();
    let spool = spool(1, 1, Overflow::Local { dir: dir.path().into(), max_bytes: 1 << 20 });
    push(&spool, 6).await;
    push(&spool, 6).await; // A retried producer starts over.
    let mut first = spool.cursor(0, 0, 0).unwrap();
    for _ in 0..4 {
        soon(first.next()).await.unwrap().unwrap();
    }
    first.ack(2).unwrap();
    let mut second = spool.cursor(0, 0, 2).unwrap();
    assert_eq!(drain(&mut second).await, (2..6).map(|seq| bytes(seq, SIZE)).collect::<Vec<_>>());
    assert!(soon(first.next()).await.is_err(), "replaced");
    assert!(spool.cursor(0, 0, 1).is_err(), "payload 1 is released");
}

#[tokio::test]
async fn failures_reach_both_sides() {
    let dir = TempDir::new().unwrap();
    let spool = spool(1, 1, Overflow::Local { dir: dir.path().into(), max_bytes: 0 });
    let mut cursor = spool.cursor(0, 0, 0).unwrap();
    soon(spool.push(0, SpoolFrame { seq: 0, payload: bytes(0, SIZE), last: false })).await.unwrap();
    let gap = SpoolFrame { seq: 2, payload: bytes(2, SIZE), last: false };
    assert!(soon(spool.push(0, gap)).await.is_err(), "payload 1 is missing");
    spool.fail(runtime("cancelled"));
    assert!(soon(cursor.next()).await.unwrap().is_some(), "buffered");
    assert!(soon(cursor.next()).await.is_err());
    let late = SpoolFrame { seq: 1, payload: bytes(1, SIZE), last: false };
    assert!(soon(spool.push(0, late)).await.is_err());
}

#[tokio::test]
async fn a_producer_that_cannot_wait_is_told_that_the_spool_is_full() {
    let dir = TempDir::new().unwrap();
    let spool = spool(1, 1, Overflow::Local { dir: dir.path().into(), max_bytes: 5 * SIZE as u64 });
    let second = spool.grow().unwrap();
    let frame = |seq| SpoolFrame { seq, payload: bytes(seq, SIZE), last: false };
    let mut taken = 0;
    while soon(spool.try_push(second, frame(taken))).await.unwrap() {
        taken += 1;
    }
    assert!((4..=9).contains(&taken), "{taken}");
    let mut cursor = spool.cursor(second, 0, 0).unwrap();
    for seq in 0..taken {
        assert_eq!(soon(cursor.next()).await.unwrap(), Some(frame(seq)));
        cursor.ack(seq + 1).unwrap();
    }
    assert!(soon(spool.try_push(second, frame(taken))).await.unwrap(), "the refused frame was not lost");
    assert!(spool.usage().1 == 0, "read files give their space back");
}
