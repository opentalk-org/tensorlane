//! One host per store: the first opener of a store directory hosts it, later openers dial it by
//! any path that names the same directory, and a dialer takes over hosting when the host goes.
//! Two `Embed`s in one process contend for the host lock as two processes would (flock locks
//! belong to the open file).

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use fg_embed::{Config, Embed};
use fg_testkit::{TempStore, eventually};
use std::{sync::Arc, time::Duration};

fn rows(ids: &[&str]) -> RecordBatch {
    let id: ArrayRef = Arc::new(StringArray::from(ids.to_vec()));
    let x: ArrayRef = Arc::new(Int64Array::from_iter_values(0..ids.len() as i64));
    RecordBatch::try_from_iter([("id", id), ("x", x)]).unwrap()
}

async fn count(p: &Embed) -> i64 {
    let batches = p.sql("SELECT count(*) AS n FROM t").await.unwrap();
    arrow_array::cast::AsArray::as_primitive::<arrow_array::types::Int64Type>(batches[0].column(0)).value(0)
}

#[tokio::test(flavor = "multi_thread")]
async fn one_host_per_store_by_any_path_and_a_dialer_takes_over() {
    let s = TempStore::default();
    let (dir, link) = (s.dir.path().join("store"), s.dir.path().join("link"));
    let host = Embed::open(Config::at(dir.to_str().unwrap()).await.unwrap()).await.unwrap();
    assert!(host.hosts(), "the first opener hosts");
    std::os::unix::fs::symlink(&dir, &link).unwrap();
    let other = Embed::open(Config::at(link.to_str().unwrap()).await.unwrap()).await.unwrap();
    assert!(!other.hosts(), "a symlink names the same store: it dials the host");
    host.define("t", rows(&["a"])).await.unwrap();
    assert_eq!(count(&other).await, 1);
    drop(host);
    eventually(Duration::from_secs(10), async || other.link().is_lost()).await; // its tasks end
    assert_eq!(count(&other).await, 1, "a dialer whose host went reopens the store");
    assert!(other.hosts(), "and hosts it");
    other.define("t", rows(&["a", "b"])).await.unwrap();
    let third = Embed::open(Config::at(dir.to_str().unwrap()).await.unwrap()).await.unwrap();
    assert!(!third.hosts());
    assert_eq!(count(&third).await, 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_project_registry_keeps_every_concurrent_opener() {
    let s = TempStore::default();
    let home = s.dir.path().join("home");
    // SAFETY: this test binary's only test that reads HOME; set before any task starts.
    unsafe { std::env::set_var("HOME", &home) };
    unsafe { std::env::set_var("XDG_CACHE_HOME", home.join("cache")) };
    let stores: Vec<String> =
        (0..16).map(|i| s.dir.path().join(format!("s{i}")).display().to_string()).collect();
    let mut tasks = vec![];
    for (i, store) in stores.iter().cloned().enumerate() {
        tasks.push(tokio::spawn(
            async move { Config::project(&format!("p{i}"), Some(&store)).await.map(drop) },
        ));
    }
    for t in tasks {
        t.await.unwrap().unwrap();
    }
    let known = std::fs::read_to_string(home.join(".fieldgraph/projects")).unwrap();
    assert_eq!(known.lines().count(), 16, "{known}");
}
