use super::*;
use crate::engine::tests::store;
use crate::engine::{Sink, drive};
use crate::publish::Publisher;
use crate::stamp::{CHUNK_ROWS, mismatch, split};
use crate::upload::{Outbox, Window};
use arrow_array::cast::AsArray;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use fg_link::{Carrier, Faults, Link, pair};
use fg_logic::ir::{OpSpec, Param};
use fg_model::ids::{FileId, GenId};
use fg_model::wire::{Part, Yield};
use fg_store::catalog::Catalog;
use fg_store::objstore::Store;
use std::time::Duration;

fn n(rows: usize) -> RecordBatch {
    let v: ArrayRef = Arc::new(Int64Array::from_iter_values(0..rows as i64));
    RecordBatch::try_from_iter([("v", v)]).unwrap()
}

/// A 1→N op `_o` over table 1, reading no stream.
fn spec(op: OpSpec, params: Vec<(String, Param)>, id_field: String) -> Spec {
    let (name, constants, over, streams) = ("_o".into(), vec![], TableId(1), vec![]);
    Spec { name, op, params, constants, id_field, over, rank: None, streams }
}

#[test]
fn split_keeps_both_limits_and_holds_nothing() {
    let sizes = |cs: Vec<RecordBatch>| cs.iter().map(|c| c.num_rows()).collect::<Vec<_>>();
    assert_eq!(sizes(split(n(1000))), [1000], "nothing waits for more");
    assert_eq!(sizes(split(n(2 * CHUNK_ROWS + 28))), [CHUNK_ROWS, CHUNK_ROWS, 28]);
    let wide: ArrayRef = Arc::new(StringArray::from(vec!["x".repeat(5 << 20); 3]));
    let wide = RecordBatch::try_from_iter([("v", wide)]).unwrap();
    assert_eq!(sizes(split(wide)), [1, 1, 1], "or by CHUNK_BYTES");
}

#[test]
fn one_to_n_retry_reconciles_from_first_mismatch() {
    let k = |b: u8| Key([b; 16]);
    let sent = [k(1), k(2), k(3)];
    assert_eq!(mismatch(&sent, &[k(1), k(2)], 0), None, "committed children are skipped");
    assert_eq!(mismatch(&sent, &[k(1), k(9), k(3)], 0), Some(1), "the tail from the mismatch is redone");
    assert_eq!(mismatch(&sent, &[k(3), k(4)], 2), None, "a later chunk compares from its first child");
}

/// A worker yielding `x × scale` records `{v: i}` per parent (row of a call) in batches of `per`;
/// it fails a parent's first attempt after one batch when `x` is 2. Counts its calls.
async fn expander(per: usize, scale: usize) -> (Link, Arc<std::sync::atomic::AtomicUsize>) {
    expander_of(per, scale, false).await
}

/// `expander`; `together` sends a call's yields in one `Yield`, each tagged with its parent (as
/// the Python worker does), the ones before a failure first.
async fn expander_of(
    per: usize,
    scale: usize,
    together: bool,
) -> (Link, Arc<std::sync::atomic::AtomicUsize>) {
    let (node, w) = pair(Carrier::Mem(Faults::default())).await.unwrap();
    let tried = Arc::new(std::sync::Mutex::new(0));
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    tokio::spawn(async move {
        while let Some(s) = w.accept().await {
            let (tried, calls) = (tried.clone(), Arc::clone(&counted));
            tokio::spawn(async move {
                let Ok(Some(Msg::Call(c))) = s.recv().await else { return };
                calls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                let xs = c.args.column(0).as_primitive::<arrow_array::types::Int64Type>().values().to_vec();
                let mut held: Vec<(u32, i64)> = vec![];
                let flush = |held: &mut Vec<(u32, i64)>| {
                    let (rows, vs): (Vec<u32>, Vec<i64>) = std::mem::take(held).into_iter().unzip();
                    let (row, v): (u32, ArrayRef) = (rows[0], Arc::new(Int64Array::from(vs)));
                    let tag: ArrayRef = Arc::new(arrow_array::UInt32Array::from(rows));
                    let body = RecordBatch::try_from_iter([("v", v), ("__fg_row", tag)]).unwrap();
                    Msg::Yield(Yield { row, read: vec![], body })
                };
                for (row, x) in xs.into_iter().enumerate().map(|(r, x)| (r as u32, x as usize)) {
                    for (i, start) in (0..x * scale).step_by(per).enumerate() {
                        if x == 2 && i == 1 && std::mem::replace(&mut *tried.lock().unwrap(), 1) == 0 {
                            let (type_name, message, traceback) = ("E".into(), "".into(), "".into());
                            if !held.is_empty() {
                                s.send(flush(&mut held)).await.unwrap();
                            }
                            return drop(s.send(Msg::Error { type_name, message, traceback }).await);
                        }
                        let end = (start + per).min(x * scale) as i64;
                        if together {
                            held.extend((start as i64..end).map(|v| (row, v)));
                            continue;
                        }
                        let v: ArrayRef = Arc::new(Int64Array::from_iter_values(start as i64..end));
                        let body = RecordBatch::try_from_iter([("v", v)]).unwrap();
                        s.send(Msg::Yield(Yield { row, read: vec![], body })).await.unwrap();
                    }
                }
                if !held.is_empty() {
                    s.send(flush(&mut held)).await.unwrap();
                }
                drop(s.send(Msg::Mark(Mark::End)).await);
            });
        }
    });
    (node, calls)
}

/// A sink publishing to a fake coordinator link, and its downstream edge.
async fn sink(store: Store) -> (Sink, Link, mpsc::Receiver<Msg>, (Arc<Outbox>, Link)) {
    let (node, coordinator) = pair(Carrier::Mem(Faults::default())).await.unwrap();
    let outbox = Outbox::new(Window::new(1 << 30), 1..99);
    let mut p = Publisher::new(GenId(1), TableId(2), node.open("publish").await.unwrap(), outbox.clone());
    p.errors_to = Some((fg_store::system::ERRORS, fg_model::ids::JobId(1), TableId(9), (4, 0)));
    let (out, downstream) = mpsc::channel(64);
    (Sink::new(store, p, out, Duration::from_secs(3600)), coordinator, downstream, (outbox, node))
}

/// The first part the coordinator gets.
async fn part(coordinator: &Link) -> Part {
    let s = coordinator.accept().await.unwrap();
    loop {
        if let Some(Msg::Part(p)) = s.recv().await.unwrap() {
            return *p;
        }
    }
}

/// A first run's reuse over table 1 at version 9: nothing expanded before.
fn fresh() -> Reuse {
    let work = fg_model::lease::Work::Graph(vec![]);
    let mut lease = fg_model::lease::Lease::new(fg_model::ids::JobId(1), GenId(1), TableId(2), work, 0..1);
    lease.lance = vec![(TableId(1), 9)];
    let (st, _) = crate::cell::tests::rows(&[]);
    Reuse::of(&lease, &spec(st.op, st.params, String::new()))
}

/// A parent failing for good after its first chunk stays `partial`, with no `done(n)`: no hit, and
/// the lease names its fragment not expanded, so the next run calls it again.
#[tokio::test]
async fn partial_parent_is_not_a_hit() {
    let (st, input) = crate::cell::tests::rows(&[(5, 0, 2)]);
    let mut op = st.op.clone();
    (op.exec.retries, op.exec.timeout_ms) = (1, None);
    let slots = (Slots::over(vec![expander(1100, 1000).await.0]), 8);
    let drivers: Vec<Box<dyn Driver>> =
        vec![Box::new(Expand::new(spec(op, st.params, "id".into()), slots, None, fresh()))];
    let ((sink, coordinator, _down, (outbox, _node)), (events, feed)) =
        (sink(store()).await, mpsc::channel(8));
    let rows = Msg::Rows { batch: input, file: FileId(5) };
    events.send(Ok(Event { table: TableId(1), msg: rows })).await.unwrap();
    drop(events);
    tokio::spawn(async move { drive(drivers, (feed, &[]), sink, (&outbox, Duration::from_secs(5))).await });
    let (s, mut parents, mut expanded) = (coordinator.accept().await.unwrap(), vec![], vec![]);
    let mut last = None;
    while last.is_none() {
        let Some(Msg::Part(p)) = s.recv().await.unwrap() else { continue };
        drop(s.send(Msg::Ack { seq: p.seq, ids: 0..0, blocks: 0..0, siblings: vec![] }).await);
        parents.extend(p.parents.iter().map(|r| r.status));
        (expanded, last) = ([expanded, p.expanded].concat(), p.last);
    }
    assert_eq!(parents, [ParentStatus::Partial(1100)], "its first chunk landed; no done(n)");
    assert!(expanded.is_empty(), "its fragment is not expanded");
}

#[tokio::test]
async fn parents_stream_chunks_in_order_and_a_retry_rewrites_nothing_it_sent() {
    let (st, input) = crate::cell::tests::rows(&[(5, 0, 1), (5, 1, 2)]);
    let mut op = st.op.clone();
    (op.exec.retries, op.exec.timeout_ms) = (2, None);
    let drivers: Vec<Box<dyn Driver>> = vec![Box::new(Expand::new(
        spec(op, st.params, "id".into()),
        (Slots::over(vec![expander(1100, 1000).await.0]), 8),
        None,
        fresh(),
    ))];
    let ((sink, coordinator, mut downstream, (outbox, _node)), (events, feed)) =
        (sink(store()).await, mpsc::channel(8));
    let rows = Msg::Rows { batch: input, file: FileId(5) };
    events.send(Ok(Event { table: TableId(1), msg: rows })).await.unwrap();
    drop(events);
    tokio::spawn(async move { drive(drivers, (feed, &[]), sink, (&outbox, Duration::from_secs(5))).await });
    let part = part(&coordinator).await;
    let rows: Vec<u64> = part.files.iter().map(|f| f.rows).collect();
    assert!(rows.len() <= 2 && rows.iter().sum::<u64>() == 3000, "fragments of CHUNK_ROWS: {rows:?}");
    let done = part.parents.iter().filter(|p| matches!(p.status, ParentStatus::Done(_)));
    let done: Vec<_> = done.map(|p| p.status).collect();
    assert_eq!(done, [ParentStatus::Done(1000), ParentStatus::Done(2000)], "in parent order");
    assert!(part.voids.is_empty(), "the retry matched what the failed attempt sent");
    let mut parents = vec![];
    while let Some(Msg::Rows { batch, .. }) = downstream.recv().await {
        let pos = Pos::from_arrow(batch.column_by_name("_pos").unwrap().as_list::<i32>()).unwrap();
        parents.extend(pos.iter().map(|p| p.0[0]));
    }
    assert!(parents.len() == 3000 && parents.is_sorted(), "children leave in _pos order");
}

#[tokio::test]
async fn a_deleted_parent_voids_its_children_running_ended_or_committed() {
    let s = fg_testkit::TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let catalog = Catalog::open(s.dir.path().join("c.sqlite").to_str().unwrap()).await.unwrap();
    let t = catalog.create_table("out").await.unwrap();
    let pos: Vec<Pos> = [[1, 0], [2, 7], [3, 0], [4, 0]].iter().map(|p| Pos(p.to_vec())).collect();
    let ids: ArrayRef = Arc::new(StringArray::from(vec!["a", "b", "c", "d"]));
    let rows =
        RecordBatch::try_from_iter([("_id", ids), ("_pos", Arc::new(Pos::to_arrow(&pos)) as ArrayRef)]);
    let f = fg_store::tables::write_fragment(&store, t, FileId(16), &rows.unwrap()).await.unwrap();
    let change = fg_store::tables::Change { table: t, files: vec![f], deletes: vec![], job: None };
    fg_store::tables::commit(&store, &catalog, &[change]).await.unwrap();
    let v = catalog.head(t).await.unwrap().unwrap();
    let (st, _) = crate::cell::tests::rows(&[]);
    let (op, params, id_field) = (st.op, st.params, "id".into());
    let spec = spec(op, params, id_field);
    let (mut sink, coordinator, _downstream, _outbox) = sink(store).await;
    let mut e = Expand::new(spec, (Slots::over(vec![]), 8), Some((t, v)), fresh());
    for (p, file) in [(1, 30), (2, 31)] {
        let task = e.s.tasks.spawn(std::future::pending());
        let (pos, call, at) = (Pos(vec![p]), Key([p as u8; 16]), Row { file: FileId(5), row: p as u32 });
        e.s.open.insert(pos, Open { call, at, task, chunks: vec![(0, FileId(file), 0, 3)], held: None });
    }
    e.s.ended.insert(Pos(vec![3]), vec![(0, FileId(32), 0, 2)]);
    e.void(vec![PosRange { lo: Pos(vec![2]), hi: Some(Pos(vec![4])) }], &mut sink).await.unwrap();
    assert_eq!(e.s.open.keys().map(|p| p.0[0]).collect::<Vec<_>>(), [1]);
    // A void of one running parent's position waits for the row's next version (a relabel goes on).
    e.voided(vec![PosRange { lo: Pos(vec![1]), hi: Pos(vec![1]).successor() }], &mut sink).await.unwrap();
    assert_eq!((e.s.open.len(), e.s.vet.0.len()), (1, 1), "parent 1 still runs, vetted");
    tokio::spawn(async move { sink.publish(Round::Now).await });
    let voids = part(&coordinator).await.voids;
    assert_eq!(voids, [(FileId(31), vec![0, 1, 2]), (FileId(32), vec![0, 1]), (FileId(16), vec![1, 2])]);
    assert!(e.s.tasks.join_next().await.unwrap().unwrap_err().is_cancelled(), "a running call stops");
}

#[tokio::test]
async fn small_parents_share_one_fragment_and_each_is_done_after_it_lands() {
    let (st, input) = crate::cell::tests::rows(&(1..=10).map(|x| (5, x as u32, x)).collect::<Vec<_>>());
    let (op, params, id_field) = (st.op, st.params, "id".into());
    let spec = spec(op, params, id_field);
    let expand = Expand::new(spec, (Slots::over(vec![expander(1100, 1).await.0]), 8), None, fresh());
    let ((sink, coordinator, mut downstream, (outbox, _node)), (events, feed)) =
        (sink(store()).await, mpsc::channel(8));
    events
        .send(Ok(Event { table: TableId(1), msg: Msg::Rows { batch: input, file: FileId(5) } }))
        .await
        .unwrap();
    drop(events);
    let drivers: Vec<Box<dyn Driver>> = vec![Box::new(expand)];
    tokio::spawn(async move { drive(drivers, (feed, &[]), sink, (&outbox, Duration::from_secs(5))).await });
    let (s, mut files, mut done) = (coordinator.accept().await.unwrap(), vec![], 0);
    while done < 10 {
        if let Some(Msg::Part(p)) = s.recv().await.unwrap() {
            files.extend(p.files.iter().map(|f| f.rows));
            done += p.parents.iter().filter(|p| matches!(p.status, ParentStatus::Done(_))).count();
        }
    }
    assert_eq!(files, [55], "one fragment, not ten");
    let Some(Msg::Rows { batch, .. }) = downstream.recv().await else { panic!("rows downstream") };
    let pos = Pos::from_arrow(batch.column_by_name("_pos").unwrap().as_list::<i32>()).unwrap();
    assert!(pos.len() == 55 && pos.is_sorted(), "in _pos order, at their offsets in the fragment");
}

#[tokio::test]
async fn many_parents_share_calls_and_each_keeps_its_children_order_and_retry() {
    // 2,000 small parents: parent i has i % 3 children; the first with 2 fails after one. A call
    // sends its parents' children together, each tagged with its parent.
    let n = 2000;
    let (st, input) = crate::cell::tests::rows(&(1..=n).map(|i| (5, i as u32, i)).collect::<Vec<_>>());
    let x: ArrayRef = Arc::new(Int64Array::from_iter_values((1..=n).map(|i| i % 3)));
    let input = input.project(&[0, 1, 2]).unwrap();
    let input = RecordBatch::try_from_iter(
        input
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .zip(input.columns().to_vec())
            .chain([("x".to_owned(), x)]),
    )
    .unwrap();
    let (mut op, params, id_field) = (st.op, st.params, "id".into());
    op.exec.retries = 2;
    let spec = spec(op, params, id_field);
    let (worker, calls) = expander_of(1, 1, true).await;
    let expand = Expand::new(spec, (Slots::over(vec![worker]), 8), None, fresh());
    let ((sink, coordinator, mut downstream, (outbox, _node)), (events, feed)) =
        (sink(store()).await, mpsc::channel(8));
    let rows = Msg::Rows { batch: input, file: FileId(5) };
    events.send(Ok(Event { table: TableId(1), msg: rows })).await.unwrap();
    drop(events);
    let drivers: Vec<Box<dyn Driver>> = vec![Box::new(expand)];
    tokio::spawn(async move { drive(drivers, (feed, &[]), sink, (&outbox, Duration::from_secs(5))).await });
    let (s, mut done, mut voids) = (coordinator.accept().await.unwrap(), vec![], 0);
    while done.len() < n as usize {
        let Ok(got) = tokio::time::timeout(Duration::from_secs(3), s.recv()).await else {
            let have: std::collections::BTreeSet<u32> = done.iter().map(|d: &(u32, u64)| d.0).collect();
            let missing: Vec<u32> = (1..=n as u32).filter(|i| !have.contains(i)).collect();
            panic!("no Done after 3 s for parents {missing:?}");
        };
        if let Some(Msg::Part(p)) = got.unwrap() {
            voids += p.voids.len();
            done.extend(p.parents.iter().filter_map(|p| match p.status {
                ParentStatus::Done(c) => Some((p.parent.row, c)),
                _ => None,
            }));
        }
    }
    let want: Vec<(u32, u64)> = (1..=n).map(|i| (i as u32, (i % 3) as u64)).collect();
    done.sort();
    assert!(done == want, "each parent is done once with all its children");
    assert_eq!(voids, 0, "the retry matched what the failed attempt sent");
    let mut pos = vec![];
    while let Ok(Some(Msg::Rows { batch, .. })) =
        tokio::time::timeout(Duration::from_millis(200), downstream.recv()).await
    {
        pos.extend(Pos::from_arrow(batch.column_by_name("_pos").unwrap().as_list::<i32>()).unwrap());
    }
    let mut each: std::collections::BTreeMap<i64, Vec<i64>> = Default::default();
    pos.iter().for_each(|p| each.entry(p.0[0]).or_default().push(p.0[1]));
    let got: Vec<(i64, Vec<i64>)> = each.into_iter().collect();
    let want: Vec<(i64, Vec<i64>)> =
        want.iter().filter(|w| w.1 > 0).map(|w| (w.0 as i64, (0..w.1 as i64).collect())).collect();
    assert!(got == want, "each parent's children, once each and in order");
    let calls = calls.load(std::sync::atomic::Ordering::Relaxed);
    assert!(calls <= n as usize / 16, "{calls} calls for {n} quick parents");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slow_parent_hands_the_parents_after_it_to_calls_of_their_own() {
    // One call over parents x = 1, 2, 3; parent 2 holds until `go`, and the worker gives up
    // parent 3 (`Gave`), so parent 3 goes alone.
    let (node, w) = pair(Carrier::Mem(Faults::default())).await.unwrap();
    let (go, seen) = (Arc::new(tokio::sync::Notify::new()), mpsc::unbounded_channel());
    let (gate, tell) = (go.clone(), seen.0);
    tokio::spawn(async move {
        while let Some(s) = w.accept().await {
            let (gate, tell) = (gate.clone(), tell.clone());
            tokio::spawn(async move {
                let Ok(Some(Msg::Call(c))) = s.recv().await else { return };
                let xs = c.args.column(0).as_primitive::<arrow_array::types::Int64Type>().values().to_vec();
                tell.send(xs.clone()).unwrap();
                for (row, x) in xs.into_iter().enumerate() {
                    if x == 2 {
                        drop(s.send(Msg::Gave(row as u64 + 1)).await);
                        gate.notified().await;
                    }
                    let body = n(1);
                    drop(s.send(Msg::Yield(Yield { row: row as u32, read: vec![], body })).await);
                    if x == 2 {
                        break;
                    }
                }
                drop(s.send(Msg::Mark(Mark::End)).await);
            });
        }
    });
    let (st, input) = crate::cell::tests::rows(&[(5, 0, 1), (5, 1, 2), (5, 2, 3)]);
    let (op, params, id_field) = (st.op, st.params, "id".into());
    let spec = spec(op, params, id_field);
    let expand = Expand::new(spec, (Slots::over(vec![node]), 8), None, fresh());
    (0..2).for_each(|_| expand.limit.timed(4, Duration::ZERO)); // calls of 4 parents
    let ((sink, _coordinator, _downstream, (outbox, _node)), (events, feed)) =
        (sink(store()).await, mpsc::channel(8));
    events
        .send(Ok(Event { table: TableId(1), msg: Msg::Rows { batch: input, file: FileId(5) } }))
        .await
        .unwrap();
    let drivers: Vec<Box<dyn Driver>> = vec![Box::new(expand)];
    tokio::spawn(async move { drive(drivers, (feed, &[]), sink, (&outbox, Duration::from_secs(5))).await });
    let mut seen = seen.1;
    assert_eq!(seen.recv().await.unwrap(), [1, 2, 3], "one call for the three parents");
    let alone = tokio::time::timeout(Duration::from_secs(3), seen.recv()).await;
    assert_eq!(alone.expect("parent 3 is not held back by parent 2").unwrap(), [3]);
    go.notify_one();
}

#[tokio::test]
async fn a_copy_writer_never_ends_its_table_edge_at_its_source_end() {
    use fg_logic::ir::{GraphSpec, LeaseIr, Name, Node};
    let s = fg_testkit::TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    // Table `m` (2) copies `a` (10) and `b` (11): two writers in one lease.
    let mut graph = GraphSpec::default();
    for (source, rank) in [("a", 1), ("b", 2)] {
        let name = Name::Writer { table: "m".into(), source: source.into() };
        graph.nodes.insert(name, Node::Writer { column: None, rank: Some(rank) });
    }
    let run: Vec<Name> = graph.nodes.keys().cloned().collect();
    let ir = LeaseIr { graph, run, read: vec![] };
    use fg_model::{
        ids::JobId,
        wire::{Lease, Work},
    };
    let mut lease = Lease::new(JobId(1), GenId(1), TableId(2), Work::Graph(ir.encode()), 0..9);
    lease.heads = vec![("a".into(), TableId(10), Some(1)), ("b".into(), TableId(11), Some(1))];
    let mut writers = crate::writer::writers(&lease, &ir).unwrap();
    let (mut sink, _coordinator, mut downstream, _keep) = sink(store).await;
    let end = |t| crate::engine::Event { table: TableId(t), msg: Msg::Mark(Mark::End) };
    writers[0].event(end(10), &mut sink).await.unwrap();
    drop(sink);
    assert!(downstream.recv().await.is_none(), "a's end does not end m's edge while b still copies");
}
