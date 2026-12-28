use std::sync::Mutex;

use futures_util::TryStreamExt;
use tl_core::runtime;
use tl_storage::{SlabTier, Storage};

use super::*;

/// Serves some values from memory, possibly wrong ones, and records what it was asked for.
#[derive(Default)]
struct Peer {
    values: Mutex<Vec<(Extent, Bytes)>>,
    asked: Mutex<Vec<Extent>>,
    down: Mutex<bool>,
}

#[async_trait]
impl PeerFetcher for Peer {
    async fn fetch(&self, extents: &[Extent]) -> Result<Vec<Option<Bytes>>> {
        self.asked.lock().unwrap().extend_from_slice(extents);
        if *self.down.lock().unwrap() {
            return Err(runtime("peer is gone"));
        }
        let values = self.values.lock().unwrap();
        let find = |extent: &Extent| values.iter().find(|(e, _)| e == extent).map(|(_, data)| data.clone());
        Ok(extents.iter().map(find).collect())
    }
}

#[tokio::test]
async fn looks_in_the_slab_then_at_peers_then_in_the_store() {
    let peer = Arc::new(Peer::default());
    let Fixture { objects, storage, .. } = fixture(16 << 20, Some(peer.clone()));
    let chunks: Vec<_> = (0..4).map(|i| noise(i, 50_000)).collect();
    let extents = pack(&storage, &chunks).await;
    let asked = || std::mem::take(&mut *peer.asked.lock().unwrap());
    objects.take();
    peer.values.lock().unwrap().push((extents[1].clone(), chunks[1].clone()));

    storage.read_with_tier(&extents[..1], SlabTier::Pin).await.unwrap();
    assert_eq!((objects.take(), asked()), ((1, 1, 0), extents[..1].to_vec()));
    // 0 is in the slab, 1 at the peer, 2 and 3 in the store. Replies keep the caller's order.
    let order = [3, 1, 0, 2, 3].map(|i| extents[i].clone());
    let expected = [3, 1, 0, 2, 3].map(|i: usize| chunks[i].clone());
    assert_eq!(storage.read_with_tier(&order, SlabTier::Pin).await.unwrap(), expected);
    // Extent 3 is asked for once although the caller wants it twice.
    assert_eq!((objects.take(), asked().len()), ((1, 2, 0), 3));
    assert_eq!(storage.read(&order).await.unwrap(), expected);
    assert_eq!((objects.take(), asked().len()), ((0, 0, 0), 0));
}

#[tokio::test]
async fn tiers_admit_on_the_first_second_or_no_read() {
    let Fixture { objects, storage, .. } = fixture(16 << 20, None);
    let chunks: Vec<_> = (0..3).map(|i| noise(i, 1000)).collect();
    let extents = pack(&storage, &chunks).await;
    objects.take();
    for (i, (tier, requests)) in
        [(SlabTier::Pin, 1), (SlabTier::Demand, 2), (SlabTier::Bypass, 4)].into_iter().enumerate()
    {
        for _ in 0..4 {
            assert_eq!(storage.read_with_tier(&extents[i..=i], tier).await.unwrap(), chunks[i..=i]);
        }
        assert_eq!(objects.take().0, requests, "{tier:?}");
    }
}

#[tokio::test]
async fn repeats_within_one_call_count_as_one_read() {
    let Fixture { objects, storage, .. } = fixture(16 << 20, None);
    let chunk = noise(0, 1000);
    let extent = pack(&storage, std::slice::from_ref(&chunk)).await.remove(0);
    objects.take();
    for requests in [(1, 1, 0), (1, 1, 0), (0, 0, 0)] {
        let found = storage.read(&[extent.clone(), extent.clone()]).await.unwrap();
        assert_eq!(found, [chunk.clone(), chunk.clone()]);
        assert_eq!(found[0].as_ptr(), found[1].as_ptr());
        assert_eq!(objects.take(), requests);
    }
    // The same range with another hash is another value.
    let wrong = Extent { hash: [7; 32], ..extent.clone() };
    assert!(storage.read(&[extent, wrong]).await.is_err());
}

#[tokio::test]
async fn bad_peers_are_misses_but_bad_objects_are_errors() {
    let peer = Arc::new(Peer::default());
    let Fixture { objects, storage, .. } = fixture(16 << 20, Some(peer.clone()));
    let chunks = [noise(0, 1000)];
    let extents = pack(&storage, &chunks).await;
    peer.values.lock().unwrap().push((extents[0].clone(), noise(1, 1000)));
    assert_eq!(storage.read_with_tier(&extents, SlabTier::Bypass).await.unwrap(), chunks);
    *peer.down.lock().unwrap() = true;
    assert_eq!(storage.read_with_tier(&extents, SlabTier::Bypass).await.unwrap(), chunks);

    objects.put(&extents[0].key, Payload::Bytes(noise(2, 2000))).await.unwrap();
    for _ in 0..3 {
        assert!(storage.read_with_tier(&extents, SlabTier::Pin).await.is_err());
    }
    let mut extent = extents[0].clone();
    extent.offset = u64::MAX;
    assert!(storage.read(&[extent]).await.is_err());
    let empty = Extent { hash: raw_hash(b""), ..Extent::default() };
    assert_eq!(storage.read(&[empty]).await.unwrap(), [Bytes::new()]);
    assert!(storage.read(&[]).await.unwrap().is_empty());
}

#[tokio::test]
async fn reads_several_origins_registered_later() {
    let Fixture { dir, objects, storage } = fixture(16 << 20, None);
    let upstream = Counted::open(&dir, "upstream");
    let id = ObjectRouter::origin_id("r2://bucket/upstream");
    let writer = KernelStorage::open(ObjectRouter::new(upstream.clone()), config(&dir, 0), None).unwrap();
    let (ours, theirs) = (noise(0, 5000), noise(1, 5000));
    let mut extents = pack(&storage, std::slice::from_ref(&ours)).await;
    extents.extend(pack(&writer, std::slice::from_ref(&theirs)).await);
    extents[1].origin = id;
    upstream.take();

    assert!(matches!(storage.read(&extents).await, Err(tl_core::Error::NotFound(_))));
    assert!(storage.register_origin(0, upstream.clone()).is_err());
    storage.register_origin(id, upstream.clone()).unwrap();
    objects.take();
    assert_eq!(storage.read(&extents).await.unwrap(), [ours, theirs]);
    assert_eq!((objects.take(), upstream.take()), ((1, 1, 0), (1, 1, 0)));
}

#[tokio::test]
async fn small_streams_ask_peers_and_large_ones_the_store() {
    let peer = Arc::new(Peer::default());
    let Fixture { objects, storage, .. } = fixture(0, Some(peer.clone()));
    let chunks = [noise(0, 50_000), noise(1, 5 << 20)];
    let extents = pack(&storage, &chunks).await;
    peer.values.lock().unwrap().extend(extents.iter().cloned().zip(chunks.clone()));
    objects.take();
    for (i, requests) in [(0, 0), (1, 1)] {
        let parts = storage.read_stream(&extents[i], Some(10..2000)).await.unwrap();
        assert_eq!(parts.try_collect::<Vec<_>>().await.unwrap().concat(), chunks[i][10..2000]);
        assert_eq!(objects.take().0, requests);
    }
    // Wrong bytes from the peer are a miss.
    peer.values.lock().unwrap()[0].1 = noise(2, 50_000);
    let parts = storage.read_stream(&extents[0], None).await.unwrap();
    assert_eq!(parts.try_collect::<Vec<_>>().await.unwrap().concat(), chunks[0]);
    assert_eq!(objects.take().0, 1);
}
