use std::collections::BTreeMap;
use std::ops::Range;

use futures_util::TryStreamExt;
use tl_storage::{SlabTier, Storage, TreeDiffItem, TreeEdit, TreePage};
use tl_types::PagePtr;

use super::*;

type Model = BTreeMap<Vec<u8>, Bytes>;

/// Keys of 1,000 bytes keep about 50 entries per page, so 20,000 of them need three levels.
fn key(i: u64) -> Vec<u8> {
    let mut key = format!("{i:08}").into_bytes();
    key.resize(1000, b'.');
    key
}

fn put(i: u64, value: &str) -> TreeEdit {
    TreeEdit { key: key(i), value: Some(Bytes::copy_from_slice(value.as_bytes())) }
}

fn delete(i: u64) -> TreeEdit {
    TreeEdit { key: key(i), value: None }
}

async fn scan(storage: &KernelStorage, root: &PagePtr, range: Range<Vec<u8>>) -> Vec<(Vec<u8>, Bytes)> {
    let entries: Vec<_> = storage.tree_scan(root, range).try_collect().await.unwrap();
    entries.into_iter().map(|(key, value)| (key.to_vec(), value)).collect()
}

async fn diff(storage: &KernelStorage, a: Option<&PagePtr>, b: Option<&PagePtr>) -> Vec<TreeDiffItem> {
    storage.tree_diff(a, b).try_collect().await.unwrap()
}

fn apply(model: &mut Model, edits: &[TreeEdit]) {
    for TreeEdit { key, value } in edits {
        match value {
            Some(value) => model.insert(key.clone(), value.clone()),
            None => model.remove(key),
        };
    }
}

fn model_diff(a: &Model, b: &Model) -> Vec<TreeDiffItem> {
    let keys: std::collections::BTreeSet<_> = a.keys().chain(b.keys()).collect();
    let item = |key: &Vec<u8>| {
        let (left, right) = (a.get(key).cloned(), b.get(key).cloned());
        (left != right).then(|| TreeDiffItem { key: key.clone().into(), left, right })
    };
    keys.into_iter().filter_map(item).collect()
}

/// Pages on the path to one key, which is what a point read asks for without a cache.
async fn height(f: &Fixture, root: &PagePtr) -> usize {
    f.objects.take();
    f.storage.tree_get(root, &key(0)).await.unwrap();
    f.objects.take().1
}

#[tokio::test]
async fn an_empty_tree_has_a_root() {
    let Fixture { objects, storage, .. } = fixture(0, None);
    let empty = storage.tree_update(None, &[]).await.unwrap();
    assert_eq!(objects.take(), (0, 0, 1));
    assert_eq!(storage.tree_get(&empty, b"x").await.unwrap(), None);
    assert!(scan(&storage, &empty, vec![]..vec![]).await.is_empty());
    assert!(diff(&storage, None, Some(&empty)).await.is_empty());
    assert!(diff(&storage, None, None).await.is_empty());
    let edits = [put(1, "a"), delete(2), put(1, "b")];
    let one = storage.tree_update(Some(&empty), &edits).await.unwrap();
    assert_eq!(storage.tree_get(&one, &key(1)).await.unwrap().unwrap(), "b");
    let expected = [TreeDiffItem { key: key(1).into(), left: None, right: Some("b".into()) }];
    assert_eq!(diff(&storage, None, Some(&one)).await, expected);
}

#[tokio::test]
async fn grows_to_three_levels_and_shrinks_to_nothing() {
    let f = fixture(0, None);
    let (storage, mut model) = (&f.storage, Model::new());
    let edits: Vec<_> = (0..20_000).rev().map(|i| put(i * 2, &format!("v{i}"))).collect();
    let full = storage.tree_update(None, &edits).await.unwrap();
    assert_eq!(f.objects.take(), (0, 0, 1));
    apply(&mut model, &edits);
    assert_eq!(height(&f, &full).await, 3);
    assert_eq!(scan(storage, &full, vec![]..vec![]).await, Vec::from_iter(model.clone()));
    for i in (0..40_000).step_by(997) {
        assert_eq!(storage.tree_get(&full, &key(i)).await.unwrap(), model.get(&key(i)).cloned());
    }
    for (start, end) in [(0, 1), (999, 1001), (5000, 5001), (12_345, 23_456), (39_000, 99_999)] {
        let expected: Vec<_> =
            model.range(key(start)..key(end)).map(|(key, value)| (key.clone(), value.clone())).collect();
        assert_eq!(scan(storage, &full, key(start)..key(end)).await, expected);
    }
    assert!(scan(storage, &full, key(9)..key(9)).await.is_empty());
    assert!(scan(storage, &full, key(9)..key(3)).await.is_empty());
    let tail = scan(storage, &full, key(39_990)..vec![]).await;
    assert_eq!(tail.len(), 5);

    let sparse: Vec<_> = (0..40_000).filter(|i| i % 1000 != 0).map(delete).collect();
    let small = storage.tree_update(Some(&full), &sparse).await.unwrap();
    apply(&mut model, &sparse);
    assert_eq!(height(&f, &small).await, 1);
    assert_eq!(scan(storage, &small, vec![]..vec![]).await, Vec::from_iter(model));
    let rest: Vec<_> = (0..40).map(|i| delete(i * 1000)).collect();
    let empty = storage.tree_update(Some(&small), &rest).await.unwrap();
    assert!(scan(storage, &empty, vec![]..vec![]).await.is_empty());
    // Old roots stay readable.
    assert_eq!(storage.tree_get(&full, &key(2)).await.unwrap().unwrap(), "v1");
}

#[tokio::test]
async fn random_updates_and_diffs_match_a_sorted_map() {
    let Fixture { objects, storage, .. } = fixture(0, None);
    let mut random = fastrand::Rng::with_seed(7);
    let mut history: Vec<(Option<PagePtr>, Model)> = vec![(None, Model::new())];
    for round in 0..40 {
        let (root, mut model) = history[random.usize(history.len().saturating_sub(3)..history.len())].clone();
        let (size, base) = (random.usize(1..1500), random.u64(0..6000));
        let edit = |_| {
            let i = if round % 2 == 0 { base + random.u64(0..2000) } else { random.u64(0..8000) };
            let long = "x".repeat(random.usize(0..300));
            if random.u32(0..10) < 3 + round % 5 { delete(i) } else { put(i, &long) }
        };
        let edits: Vec<_> = (0..size).map(edit).collect();
        objects.take();
        let next = storage.tree_update(root.as_ref(), &edits).await.unwrap();
        assert!(objects.take().2 <= 1);
        let before = model.clone();
        apply(&mut model, &edits);
        assert_eq!(scan(&storage, &next, vec![]..vec![]).await, Vec::from_iter(model.clone()));
        assert_eq!(diff(&storage, root.as_ref(), Some(&next)).await, model_diff(&before, &model));
        let (other, theirs) = &history[random.usize(..history.len())];
        assert_eq!(diff(&storage, Some(&next), other.as_ref()).await, model_diff(&model, theirs));
        history.push((Some(next), model));
    }
}

#[tokio::test]
async fn one_change_reads_and_writes_only_its_path() {
    let f = fixture(0, None);
    let edits: Vec<_> = (0..10_000).map(|i| put(i, "old")).collect();
    let before = f.storage.tree_update(None, &edits).await.unwrap();
    let height = height(&f, &before).await;
    assert_eq!(height, 3);
    let after = f.storage.tree_update(Some(&before), &[put(5000, "new")]).await.unwrap();
    assert_eq!(f.objects.take(), (height, height, 1));

    let changed = TreeDiffItem { key: key(5000).into(), left: Some("old".into()), right: Some("new".into()) };
    assert_eq!(diff(&f.storage, Some(&before), Some(&after)).await, [changed]);
    // Both versions of each page on the path, in two files, one round trip per level.
    assert_eq!(f.objects.take(), (2 * height, 2 * height, 0));
    assert!(diff(&f.storage, Some(&after), Some(&after)).await.is_empty());
    assert_eq!(f.objects.take(), (0, 0, 0));

    let same = f.storage.tree_update(Some(&after), &[put(5000, "new"), delete(99_999)]).await.unwrap();
    assert_eq!((same, f.objects.take().2), (after, 0));
}

#[tokio::test]
async fn no_edits_read_and_write_nothing() {
    let Fixture { objects, storage, .. } = fixture(0, None);
    let root = storage.tree_update(None, &[put(1, "a")]).await.unwrap();
    objects.take();
    assert_eq!(storage.tree_update(Some(&root), &[]).await.unwrap(), root);
    assert_eq!(objects.take(), (0, 0, 0));
}

#[tokio::test]
async fn a_diff_across_a_split_reads_only_changed_pages() {
    let f = fixture(0, None);
    let edits: Vec<_> = (0..10_000).map(|i| put(i * 1000, "old")).collect();
    let before = f.storage.tree_update(None, &edits).await.unwrap();
    assert_eq!(height(&f, &before).await, 3);
    // The 30 leaves at one place overflow the internal page above them, which had 44 children.
    let edits: Vec<_> = (1..=1600).map(|i| put(1_000_000 + i, "new")).collect();
    let after = f.storage.tree_update(Some(&before), &edits).await.unwrap();
    f.objects.take();
    assert_eq!(diff(&f.storage, Some(&before), Some(&after)).await.len(), 1600);
    // The old root, internal page and leaf, and the new root, two internal pages and about 30 leaves.
    let pages = f.objects.take().1;
    assert!((35..=37).contains(&pages), "{pages}");
}

#[tokio::test]
async fn rejects_malformed_pages_with_a_valid_hash() {
    let Fixture { objects, storage, .. } = fixture(0, None);
    let page = |level: u8, entries: &[(&[u8], &[u8])]| {
        let mut out = [b"TLB1".as_slice(), &[level, 0, 0, 0], &(entries.len() as u32).to_le_bytes()].concat();
        let mut end = 0;
        for part in entries.iter().flat_map(|(key, value)| [key, value]) {
            end += part.len() as u16;
            out.extend_from_slice(&end.to_le_bytes());
        }
        entries.iter().for_each(|(key, value)| out.extend_from_slice(&[*key, *value].concat()));
        out
    };
    let long = [b'k'; 8193];
    let cases = [
        (true, page(0, &[(b"a", b"1"), (b"b", b"2")])),
        (false, page(0, &[(b"b", b"1"), (b"a", b"2")])),
        (false, page(0, &[(b"a", b"1"), (b"a", b"2")])),
        (false, page(0, &[(&long, b"1")])),
        (false, page(1, &[(b"a", b"not a pointer")])),
    ];
    for (mpk_id, (valid, raw)) in (1..).zip(cases) {
        let page_hash = u64::from_le_bytes(raw_hash(&raw)[..8].try_into().unwrap());
        let root = PagePtr { origin_idx: 0, mpk_id, offset: 0, len: raw.len() as u32, page_hash };
        objects.put(&format!("manifests/{mpk_id:032x}.mpk"), Payload::Bytes(raw.into())).await.unwrap();
        assert_eq!(storage.tree_get(&root, b"a").await.is_ok(), valid, "{mpk_id}");
        let scanned = storage.tree_scan(&root, vec![]..vec![]).try_collect::<Vec<_>>().await;
        assert_eq!(scanned.is_ok(), valid, "{mpk_id}");
        let edit = TreeEdit { key: b"c".to_vec(), value: Some(Bytes::new()) };
        assert_eq!(storage.tree_update(Some(&root), &[edit]).await.is_ok(), valid, "{mpk_id}");
    }
}

#[tokio::test]
async fn rejects_damaged_pages_and_oversized_entries() {
    let Fixture { objects, storage, .. } = fixture(0, None);
    let edits: Vec<_> = (0..200).map(|i| put(i, "v")).collect();
    let root = storage.tree_update(None, &edits).await.unwrap();
    let wrong = PagePtr { page_hash: root.page_hash ^ 1, ..root };
    assert!(storage.tree_get(&wrong, &key(0)).await.is_err());
    assert!(storage.tree_get(&PagePtr { len: 1 << 20, ..root }, &key(0)).await.is_err());
    assert!(storage.tree_get(&PagePtr { origin_idx: 1, ..root }, &key(0)).await.is_err());

    let file = format!("manifests/{:032x}.mpk", root.mpk_id);
    let mut data = objects.get(&file).await.unwrap().unwrap().0.to_vec();
    data[500] ^= 1; // In the first leaf.
    objects.put(&file, Payload::Bytes(data.into())).await.unwrap();
    assert!(storage.tree_get(&root, &key(0)).await.is_err());
    assert!(storage.tree_scan(&root, vec![]..vec![]).try_collect::<Vec<_>>().await.is_err());
    assert!(storage.tree_diff(None, Some(&root)).try_collect::<Vec<_>>().await.is_err());
    assert!(storage.tree_update(Some(&root), &[put(0, "x")]).await.is_err());
    assert_eq!(storage.tree_get(&root, &key(199)).await.unwrap().unwrap(), "v");

    let edit = |key: usize, value: usize| TreeEdit { key: vec![1; key], value: Some(noise(0, value)) };
    let largest = 65_536 - 12 - 4;
    for (key, value) in [(8193, 0), (1, largest), (8192, largest - 8191)] {
        assert!(storage.tree_update(None, &[edit(key, value)]).await.is_err());
    }
    let big = [edit(1, largest - 1), edit(8192, largest - 8192), edit(0, largest)];
    let root = storage.tree_update(None, &big).await.unwrap();
    for TreeEdit { key, value } in &big {
        assert_eq!(storage.tree_get(&root, key).await.unwrap(), *value);
    }
}

#[tokio::test]
async fn updates_a_tree_whose_pages_lie_in_another_store() {
    let Fixture { dir, objects, storage } = fixture(0, None);
    let upstream = Counted::open(&dir, "upstream");
    let writer = KernelStorage::open(ObjectRouter::new(upstream.clone()), config(&dir, 0), None).unwrap();
    let edits: Vec<_> = (0..5000).map(|i| put(i, "theirs")).collect();
    let theirs = writer.tree_update(None, &edits).await.unwrap();

    let origin = ObjectRouter::origin_id("r2://bucket/upstream");
    storage.register_origin(origin, upstream.clone()).unwrap();
    let view = storage.with_origins(&[0, origin]);
    let fetched = PagePtr { origin_idx: 1, ..theirs };
    let ours = view.tree_update(Some(&fetched), &[put(7, "ours")]).await.unwrap();
    assert_eq!((ours.origin_idx, objects.take().2), (0, 1));
    let entries = scan(&view, &ours, vec![]..vec![]).await;
    assert_eq!(entries.len(), 5000);
    assert_eq!(entries.iter().filter(|(_, value)| value == "ours").count(), 1);
    upstream.take();
    assert_eq!(diff(&view, Some(&fetched), Some(&ours)).await.len(), 1);
    assert_eq!(upstream.take().1, 3);

    // The upstream commit's own table makes the upstream store its origin 0, which is read-only here.
    let foreign = storage.with_origins(&[origin]);
    assert_eq!(foreign.tree_get(&theirs, &key(7)).await.unwrap().unwrap(), "theirs");
    assert!(foreign.tree_update(Some(&theirs), &[put(7, "x")]).await.is_err());
}

#[tokio::test]
async fn cached_pages_need_no_requests() {
    let f = fixture(16 << 20, None);
    let edits: Vec<_> = (0..3000).map(|i| put(i, "v")).collect();
    let root = f.storage.tree_update(None, &edits).await.unwrap();
    for _ in 0..2 {
        scan(&f.storage, &root, vec![]..vec![]).await;
    }
    f.objects.take();
    assert_eq!(scan(&f.storage, &root, vec![]..vec![]).await.len(), 3000);
    assert_eq!(f.objects.take(), (0, 0, 0));
}

#[tokio::test]
async fn trees_updated_together_share_every_request() {
    let f = fixture(0, None);
    let edits: Vec<_> =
        (0..3).map(|t| (0..200 * (t + 1)).map(|i| put(i, &format!("t{t}"))).collect::<Vec<_>>()).collect();
    let new: Vec<_> = edits.iter().map(|edits| (None, &edits[..])).collect();
    let roots = f.storage.tree_update_batch(&new).await.unwrap();
    assert_eq!(f.objects.take(), (0, 0, 1));
    assert!(roots.iter().all(|root| root.mpk_id == roots[0].mpk_id));

    // One request for all roots and one for all leaves.
    let whole = roots.iter().map(|root| (*root, vec![]..vec![]));
    let mut scans = f.storage.tree_scans(whole, SlabTier::Bypass);
    let mut counts = [0; 3];
    loop {
        let entries = scans.next().await.unwrap();
        if entries.iter().all(Option::is_none) {
            break;
        }
        for (t, (key_, value)) in entries.into_iter().enumerate().filter_map(|(t, e)| Some((t, e?))) {
            assert_eq!((&key_[..], &value[..]), (&key(counts[t])[..], format!("t{t}").as_bytes()));
            counts[t] += 1;
        }
    }
    assert_eq!((counts, f.objects.take().0), ([200, 400, 600], 2));

    let (first, last) = (key(0), key(599));
    let lookups = [(roots[2], &last[..]), (roots[0], &first[..]), (roots[0], &last[..])];
    let found = f.storage.tree_get_batch(&lookups, SlabTier::Bypass).await.unwrap();
    assert_eq!(found, [Some("t2".into()), Some("t0".into()), None]);
    assert_eq!(f.objects.take().0, 2);

    // Paths of all trees are read level by level, and an unchanged tree keeps its root.
    let (change, same) = ([put(3, "new")], [put(3, "t1")]);
    let updates =
        [(Some(&roots[0]), &change[..]), (Some(&roots[1]), &same[..]), (Some(&roots[2]), &change[..])];
    let next = f.storage.tree_update_batch(&updates).await.unwrap();
    let (gets, _, puts) = f.objects.take();
    assert_eq!((gets, puts, next[1]), (2, 1, roots[1]));
    for i in [0, 2] {
        assert_eq!(f.storage.tree_get(&next[i], &key(3)).await.unwrap().unwrap(), "new");
    }
    f.objects.take();
    let nothing = [(Some(&next[0]), &[][..]), (Some(&next[1]), &same[..])];
    assert_eq!(f.storage.tree_update_batch(&nothing).await.unwrap(), next[..2]);
    assert_eq!(f.objects.take().2, 0);
}

#[tokio::test]
async fn new_pages_are_cached_as_they_are_written() {
    let f = fixture(16 << 20, None);
    let edits: Vec<_> = (0..3000).map(|i| put(i, "v")).collect();
    let root = f.storage.tree_update(None, &edits).await.unwrap();
    f.objects.take();
    assert_eq!(scan(&f.storage, &root, vec![]..vec![]).await.len(), 3000);
    assert_eq!(f.objects.take(), (0, 0, 0));
}

#[tokio::test]
async fn page_walks_visit_every_entry_and_skip_shared_pages() {
    let Fixture { objects, storage, .. } = fixture(0, None);
    let edits: Vec<_> = (0..20_000).map(|i| put(i, "value")).collect();
    let old = storage.tree_update(None, &edits).await.unwrap();
    let new = storage.tree_update(Some(&old), &[put(7, "changed")]).await.unwrap();
    let mut seen = std::collections::HashSet::new();
    let mut entries = [0, 0];
    objects.take();
    for (count, root) in entries.iter_mut().zip([old, new]) {
        let mut queue = vec![root];
        while !queue.is_empty() {
            queue.retain(|page| seen.insert(*page));
            let mut next = Vec::new();
            for page in storage.tree_pages(&queue, SlabTier::Bypass).await.unwrap() {
                match page {
                    TreePage::Internal(children) => next.extend(children),
                    TreePage::Leaf(found) => *count += found.len(),
                }
            }
            queue = next;
        }
    }
    assert_eq!(entries[0], 20_000);
    assert!(entries[1] > 0 && entries[1] < 200, "only the changed leaf is read again");
}
