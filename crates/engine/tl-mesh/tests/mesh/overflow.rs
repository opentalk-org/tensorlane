//! What a spool may put on disk, and when it gives that back.
use std::sync::Arc;

use tempfile::TempDir;
use tl_mesh::{Credit, Overflow, PartitionSpool, PayloadRef, SpoolConfig, SpoolFrame};
use tl_storage::Storage;

use crate::local::batch;
use crate::support::{Cluster, bytes, soon};

const SIZE: usize = 10_000;
const RAM: Credit = Credit { frames: 4, bytes: 4 * SIZE as u64 };

fn spool(partitions: u32, consumers: u32, ram: Credit, overflow: Overflow) -> PartitionSpool {
    PartitionSpool::new(SpoolConfig { partitions, consumers, ram, overflow }).unwrap()
}

fn local(dir: &TempDir, max_bytes: u64) -> Overflow {
    Overflow::Local { dir: dir.path().into(), max_bytes }
}

fn frame(seq: u64, payload: PayloadRef) -> SpoolFrame {
    SpoolFrame { seq, payload, last: false }
}

/// Bytes of the open files in `dir`, which have no names any more (measurable via `/proc/self/fd` on Linux).
fn on_disk(dir: &TempDir) -> Option<u64> {
    #[cfg(target_os = "linux")]
    {
        let files = std::fs::read_dir("/proc/self/fd").unwrap().filter_map(|entry| {
            let path = entry.ok()?.path();
            let target = std::fs::read_link(&path).ok()?;
            target.starts_with(dir.path()).then(|| std::fs::metadata(&path).map_or(0, |file| file.len()))
        });
        Some(files.sum())
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = dir;
        None
    }
}

async fn is_blocked<T>(task: &mut tokio::task::JoinHandle<T>) -> bool {
    tokio::time::timeout(std::time::Duration::from_millis(100), task).await.is_err()
}

#[tokio::test]
async fn a_stalled_partition_does_not_let_the_disk_grow() {
    let (dir, max_bytes) = (TempDir::new().unwrap(), 6 * SIZE as u64);
    let spool = spool(2, 1, RAM, local(&dir, max_bytes));
    let mut stalled = spool.cursor(0, 0, 0).unwrap();
    let mut active = spool.cursor(1, 0, 0).unwrap();
    // Every eviction may mix payloads of both partitions in one file, which lives as long as either.
    let mut next = 0;
    for seq in 0..300 {
        if seq % 100 == 0 {
            soon(spool.push(0, frame(next, bytes(next, SIZE)))).await.unwrap();
            next += 1;
        }
        for offset in 0..2 {
            soon(spool.push(1, frame(2 * seq + offset, bytes(seq, SIZE)))).await.unwrap();
        }
        let (ram, spilled) = spool.usage();
        assert!(ram.bytes <= RAM.bytes && spilled <= max_bytes, "{spilled}");
        if let Some(disk) = on_disk(&dir) {
            assert!(disk <= spilled, "{disk} bytes on disk, {spilled} counted");
        }
        for offset in 0..2 {
            assert_eq!(soon(active.next()).await.unwrap().unwrap().payload, bytes(seq, SIZE));
            active.ack(2 * seq + offset + 1).unwrap();
        }
    }
    for seq in 0..next {
        assert_eq!(soon(stalled.next()).await.unwrap().unwrap().payload, bytes(seq, SIZE));
    }
    stalled.ack(next).unwrap();
    assert_eq!(spool.usage(), (Credit::default(), 0));
    if let Some(disk) = on_disk(&dir) {
        assert_eq!(disk, 0);
    }
}

#[tokio::test]
async fn nothing_overflows_without_a_budget() {
    let dir = TempDir::new().unwrap();
    let spool = spool(1, 1, RAM, local(&dir, 0));
    let mut cursor = spool.cursor(0, 0, 0).unwrap();
    // Empty payloads take no bytes, and an empty batch still has a schema.
    let empty = [PayloadRef::Batch(batch(0)), bytes(0, 0)];
    for seq in 0..4 {
        soon(spool.push(0, frame(seq, empty[seq as usize % 2].clone()))).await.unwrap();
    }
    let mut fifth = tokio::spawn({
        let (spool, payload) = (spool.clone(), empty[0].clone());
        async move { spool.push(0, frame(4, payload)).await }
    });
    assert!(is_blocked(&mut fifth).await, "the ring has four slots");
    assert_eq!(spool.usage().1, 0);
    if let Some(disk) = on_disk(&dir) {
        assert_eq!(disk, 0);
    }
    soon(cursor.next()).await.unwrap().unwrap();
    cursor.ack(1).unwrap();
    soon(fifth).await.unwrap().unwrap();
}

#[tokio::test]
async fn batches_count_with_their_encoded_size() {
    // Eight bytes of rows take several hundred as an Arrow stream.
    let (dir, max_bytes) = (TempDir::new().unwrap(), 1000);
    let spool = spool(1, 1, RAM, local(&dir, max_bytes));
    let mut producer = tokio::spawn({
        let spool = spool.clone();
        async move {
            for seq in 0..100 {
                spool.push(0, frame(seq, PayloadRef::Batch(batch(1)))).await.unwrap();
            }
        }
    });
    assert!(is_blocked(&mut producer).await);
    let mut cursor = spool.cursor(0, 0, 0).unwrap();
    for seq in 0..100 {
        assert!(spool.usage().1 <= max_bytes && on_disk(&dir).is_none_or(|disk| disk <= max_bytes));
        assert_eq!(soon(cursor.next()).await.unwrap().unwrap().payload, PayloadRef::Batch(batch(1)));
        cursor.ack(seq + 1).unwrap();
    }
    soon(producer).await.unwrap();
}

#[tokio::test]
async fn a_consumer_that_left_does_not_decide_what_overflows() {
    let dir = TempDir::new().unwrap();
    let spool = spool(1, 3, RAM, local(&dir, 1 << 20));
    let (mut fast, _slow, gone) =
        (spool.cursor(0, 0, 0).unwrap(), spool.cursor(0, 1, 0).unwrap(), spool.cursor(0, 2, 0).unwrap());
    gone.close().unwrap();
    let address = |payload: &PayloadRef| match payload {
        PayloadRef::Bytes(data) => data.as_ptr(),
        _ => panic!("not bytes"),
    };
    let third = bytes(2, SIZE);
    for payload in [bytes(0, SIZE), bytes(1, SIZE), third.clone(), bytes(3, SIZE)] {
        let seq = spool.usage().0.frames;
        soon(spool.push(0, frame(seq, payload))).await.unwrap();
    }
    for _ in 0..2 {
        soon(fast.next()).await.unwrap().unwrap();
    }
    fast.ack(2).unwrap();
    // Payloads 0 and 1 wait for the slow consumer only. The others are what the fast one reads next.
    soon(spool.push(0, frame(4, bytes(4, SIZE)))).await.unwrap();
    assert_eq!(spool.usage(), (Credit { frames: 3, bytes: 3 * SIZE as u64 }, 2 * SIZE as u64));
    let next = soon(fast.next()).await.unwrap().unwrap().payload;
    assert_eq!(address(&next), address(&third), "it stayed in RAM");
}

#[tokio::test]
async fn stored_payloads_say_what_they_are() {
    let cluster = Cluster::new();
    let storage: Arc<dyn Storage> = Arc::new(cluster.storage("a", None));
    let ram = Credit { frames: 2, bytes: 1 << 20 };
    let overflow = Overflow::Packs { storage: storage.clone(), scope: "main".into() };
    let spool = spool(1, 1, ram, overflow);
    let sent = [PayloadRef::Batch(batch(5000)), bytes(7, 40_000)];
    for seq in 0..6 {
        soon(spool.push(0, frame(seq, sent[seq as usize % 2].clone()))).await.unwrap();
    }
    let (mut cursor, mut stored) = (spool.cursor(0, 0, 0).unwrap(), 0);
    for seq in 0..6 {
        let (extent, is_batch) = match soon(cursor.next()).await.unwrap().unwrap().payload {
            PayloadRef::StoredBatch(extent) => (extent, true),
            PayloadRef::Stored(extent) => (extent, false),
            payload => {
                assert_eq!(payload, sent[seq % 2]);
                continue;
            }
        };
        stored += 1;
        assert_eq!(is_batch, seq % 2 == 0);
        assert!(!storage.read(&[extent]).await.unwrap()[0].is_empty());
    }
    assert!(stored >= 4, "{stored}");
}

#[tokio::test]
async fn confirmations_match_what_was_pushed() {
    let dir = TempDir::new().unwrap();
    let spool = spool(1, 1, Credit { frames: 1, bytes: 100 }, local(&dir, 0));
    let mut cursor = spool.cursor(0, 0, 0).unwrap();
    soon(spool.push(0, frame(0, bytes(0, 100)))).await.unwrap();
    assert!(cursor.ack(2).is_err(), "payload 1 does not exist yet");
    soon(cursor.next()).await.unwrap().unwrap();
    cursor.ack(1).unwrap();
    // A producer that starts over repeats what its consumer has already. That must not fill the ring.
    let again = PartitionSpool::new(SpoolConfig {
        partitions: 1,
        consumers: 1,
        ram: Credit { frames: 1, bytes: 100 },
        overflow: local(&dir, 0),
    })
    .unwrap();
    let mut cursor = again.cursor(0, 0, 3).unwrap();
    for seq in 0..4 {
        soon(again.push(0, frame(seq, bytes(seq, 100)))).await.unwrap();
    }
    assert_eq!(soon(cursor.next()).await.unwrap().unwrap().seq, 3);
}
