use std::os::unix::fs::FileExt;
use std::path::PathBuf;

use futures_util::{TryStreamExt, stream};
use tl_storage::{SlabTier, Storage};

use super::*;

fn hex(data: &[u8]) -> String {
    blake3::hash(data).to_hex().to_string()
}

fn chunked(data: &Bytes, len: u64) -> Payload {
    let chunks: Vec<_> = data.chunks(700_001).map(|chunk| Ok(data.slice_ref(chunk))).collect();
    Payload::Stream { len, stream: Box::pin(stream::iter(chunks)) }
}

#[tokio::test]
async fn blobs_of_every_size_are_keyed_by_content_and_generation() {
    let Fixture { dir, storage, .. } = fixture(0, None);
    for (generation, len) in [(1, 0), (2, 5 << 20), ((1 << 48) - 1, (33 << 20) + 5)] {
        let data = noise(generation, len);
        let extent = storage.put_blob("s", generation, chunked(&data, len as u64)).await.unwrap();
        assert_eq!(extent.key, format!("blobs/s/{}-{generation}.blob", hex(&data)));
        assert_eq!((extent.len, extent.hash), (len as u64, raw_hash(&data)));
        assert_eq!(storage.read(std::slice::from_ref(&extent)).await.unwrap()[0], data);
        assert_eq!(storage.put_blob("s", generation, Payload::Bytes(data)).await.unwrap(), extent);
    }
    // The spool file never had a name.
    assert_eq!(std::fs::read_dir(dir.path().join("slab")).unwrap().count(), 0);
}

#[tokio::test]
async fn large_blobs_spool_to_the_system_directory_without_a_slab_directory() {
    let dir = Arc::new(tempfile::tempdir().unwrap());
    let mut config = config(&dir, 0);
    config.slab.dir = PathBuf::new();
    let router = ObjectRouter::new(Counted::open(&dir, "store"));
    let storage = KernelStorage::open(router, config, None).unwrap();
    let data = noise(0, (32 << 20) + 1);
    let extent = storage.put_blob("s", 1, chunked(&data, data.len() as u64)).await.unwrap();
    assert_eq!(extent.hash, raw_hash(&data));
}

#[tokio::test]
async fn rejects_bad_generations_scopes_and_stream_lengths() {
    let Fixture { objects, storage, .. } = fixture(0, None);
    let data = noise(0, 1 << 20);
    for generation in [0, 1 << 48, u64::MAX] {
        assert!(storage.put_blob("s", generation, Payload::Bytes(data.clone())).await.is_err());
    }
    assert!(storage.put_blob("a/b", 1, Payload::Bytes(data.clone())).await.is_err());
    for len in [data.len() as u64 - 1, data.len() as u64 + 1, 40 << 20] {
        assert!(storage.put_blob("s", 1, chunked(&data, len)).await.is_err());
    }
    assert_eq!(objects.take(), (0, 0, 0));
}

#[tokio::test]
async fn commits_are_idempotent_and_verified() {
    let Fixture { objects, storage, .. } = fixture(0, None);
    let cbor = Bytes::from_static(b"commit");
    let (hash, key) = (hex(&cbor), format!("commits/{}.cbor", hex(&cbor)));
    assert_eq!(storage.get_commit(0, &hash).await.unwrap(), None);
    let token = storage.put_commit(&hash, cbor.clone()).await.unwrap();
    assert_eq!(storage.put_commit(&hash, cbor.clone()).await.unwrap(), token);
    assert_eq!(storage.get_commit(0, &hash).await.unwrap(), Some(cbor.clone()));

    assert!(storage.put_commit(&hash, Bytes::from_static(b"other")).await.is_err());
    for bad in ["", "ab", "../x", &hash.to_uppercase(), &format!("{hash}0")] {
        assert!(storage.put_commit(bad, cbor.clone()).await.is_err(), "{bad}");
        assert!(storage.get_commit(0, bad).await.is_err(), "{bad}");
    }
    objects.put(&key, Payload::Bytes(Bytes::from_static(b"damaged"))).await.unwrap();
    assert!(storage.get_commit(0, &hash).await.is_err());
    assert!(storage.put_commit(&hash, cbor).await.is_err());
}

#[tokio::test]
async fn streams_stay_inside_the_extent() {
    for slab in [0, 16 << 20] {
        let Fixture { objects, storage, .. } = fixture(slab, None);
        let chunks = [noise(0, 100), noise(1, 3 << 20), noise(2, 100)];
        let extents = pack(&storage, &chunks).await;
        let read = async |range| {
            let parts = storage.read_stream(&extents[1], range).await?.try_collect::<Vec<_>>().await?;
            Ok::<_, tl_core::Error>(parts.concat())
        };
        for round in 0..3 {
            assert_eq!(read(None).await.unwrap(), chunks[1]);
            assert_eq!(read(Some(5..9)).await.unwrap(), chunks[1][5..9]);
            assert_eq!(read(Some(7..7)).await.unwrap(), b"");
            let end = extents[1].len;
            assert_eq!(read(Some(end - 1..end)).await.unwrap(), chunks[1][chunks[1].len() - 1..]);
            for (start, end) in [(9, 5), (0, end + 1), (end + 1, end + 1), (0, u64::MAX)] {
                assert!(read(Some(start..end)).await.is_err(), "{start}..{end}");
            }
            storage.read(&extents[1..2]).await.unwrap();
            // Two whole reads admit the chunk, after which streams need no request.
            assert_eq!(objects.take().0 == 0, slab > 0 && round == 2, "round {round}");
        }

        let mut wrong = extents[1].clone();
        wrong.hash = [7; 32];
        let whole = storage.read_stream(&wrong, None).await.unwrap().try_collect::<Vec<_>>().await;
        assert!(whole.is_err());
        wrong.offset = u64::MAX;
        assert!(storage.read_stream(&wrong, None).await.is_err());
    }
}

#[tokio::test]
async fn large_extents_stream_from_the_slab_in_checked_pieces() {
    let Fixture { dir, objects, storage } = fixture(16 << 20, None);
    let value = noise(0, 6 << 20);
    let extents = pack(&storage, &[noise(1, 100), value.clone()]).await;
    storage.read_with_tier(&extents[1..], SlabTier::Pin).await.unwrap();
    objects.take();
    let read = async |range: Option<Range<u64>>| {
        let parts = storage.read_stream(&extents[1], range).await.unwrap();
        parts.try_collect::<Vec<_>>().await.unwrap().concat()
    };
    let (first, len) = (3_000_000, value.len() as u64);
    let ranges = [first..first + 9, 1_000_000..5_000_000, 0..1, len - 1..len];
    for range in ranges.clone() {
        assert_eq!(read(Some(range.clone())).await, value[range.start as usize..range.end as usize]);
    }
    assert_eq!(read(None).await, value);
    assert_eq!(objects.take(), (0, 0, 0));

    // Damage the second piece. One request replaces everything from there on.
    let path = dir.path().join("slab/store/slab_1.bin");
    std::fs::OpenOptions::new().write(true).open(path).unwrap().write_all_at(b"damage", 500).unwrap();
    assert_eq!(read(None).await, value);
    assert_eq!(objects.take().0, 1);
    for range in ranges {
        assert_eq!(read(Some(range.clone())).await, value[range.start as usize..range.end as usize]);
    }
    assert_eq!(objects.take().0, 1);
}
