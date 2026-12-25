use crate::writer::{
    offsets::{Offsets, Tags},
    ranges::Ranges,
    routes::Routes,
};
use tl_catalog::{Completion, TableRoot};
use tl_core::{Map, Result};
use tl_owner::Owner;
use tl_storage::Local;

#[test]
fn parent_ranges_include_skew_empties_and_cross_page_seeks() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let (objects, _) = Local::open(dir.path().join("objects"), 4, 128 << 20)?;
    let store = Owner::create(dir.path().join("catalog"), objects)?;
    let count = tl_owner::MAX_PAGE as u64 / 8 + 4;
    let mut prior = Completion::default();
    prior.coverage.scopes = count;
    let mut ends = vec![0_u64];
    let mut pages = Offsets::default();
    for i in 0..count {
        let n = if i == 7 { 1 << 35 } else { i % 4 };
        let end = ends.last().unwrap() + n;
        ends.push(end);
        pages.end(end);
        if pages.full() {
            store.write(|tx, _| pages.flush(tx))?;
        }
    }
    prior.ports.insert("a".into(), TableRoot { rows: *ends.last().unwrap(), ..Default::default() });
    prior.coverage.order = store.write(|tx, _| {
        let key = pages.finish(tx, count, false)?;
        tl_owner::save_page(tx, &Map::from([("a", key)]))
    })?;
    let read = |prior: &Completion| store.read(|tx, _| Ranges::open(tx, prior, "a"));
    let mut ranges = read(&prior)?;
    for i in [3, count - 5, count - 4, 7, 0] {
        ranges.seek(&store, i)?;
        assert_eq!(ranges.next(&store)?, ends[i as usize]..ends[i as usize + 1]);
    }
    assert!(ranges.finish().is_err());
    let mut ranges = read(&prior)?;
    for window in ends.windows(2) {
        assert_eq!(ranges.next(&store)?, window[0]..window[1]);
    }
    assert!(ranges.next(&store).is_err());
    ranges.finish()?;
    prior.ports.get_mut("a").unwrap().rows += 1;
    assert!(read(&prior)?.seek(&store, count).is_err());
    Ok(())
}

#[test]
fn route_stream_preserves_cross_byte_alternation() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let (objects, _) = Local::open(dir.path().join("objects"), 4, 128 << 20)?;
    let store = Owner::create(dir.path().join("catalog"), objects)?;
    let inputs = [0, 1, 0, 4, 3, 2];
    let mut saved = Tags::new(5);
    let mut prior = Completion::default();
    let total = 180_007;
    for &tag in inputs.iter().cycle().take(total) {
        saved.append(&store, tag, 1)?;
        prior.ports.entry(tag.to_string()).or_default().rows += 1;
    }
    prior.coverage.routes = Some(store.write(|tx, _| saved.finish(tx))?);
    let mut reader = store.read(|tx, _| Routes::open(tx, &prior))?;
    for p in [5, total - 1, 174_734, 174_752, 0] {
        reader.seek(p as u64)?;
        assert_eq!(reader.next(&store)?, inputs[p % inputs.len()]);
    }
    reader.seek(0)?;
    for &expected in inputs.iter().cycle().take(total) {
        assert_eq!(reader.next(&store)?, expected);
    }
    assert!(reader.next(&store).is_err());
    reader.finish()?;
    prior.ports.get_mut("4").unwrap().rows += 1;
    assert!(store.read(|tx, _| Routes::open(tx, &prior)).is_err());
    Ok(())
}
