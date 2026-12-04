use super::*;
use fg_model::ids::{GenId, JobId};
use fg_model::lease::Work;
use fg_model::record::Coverage;

fn spec() -> Spec {
    let (st, _) = crate::cell::tests::rows(&[]);
    let (op, params, id_field, constants) = (st.op, st.params, String::new(), vec![]);
    let (name, over, streams) = ("_o".into(), TableId(1), vec![]);
    Spec { name, op, params, constants, id_field, over, rank: None, streams }
}

/// A lease over input table 1 at Lance version 9, with fragment 5 expanded at 7 under `recipe`.
fn lease(recipe: Key) -> Lease {
    let mut lease = Lease::new(JobId(1), GenId(1), TableId(2), Work::Graph(vec![]), 0..1);
    lease.lance = vec![(TableId(1), 9)];
    let (fragment, column_name, op_key, files_read) = (FileId(5), "_o".into(), Key([1; 16]), "v7".into());
    let table_id = TableId(1);
    lease.state.coverage =
        vec![Coverage { table_id, fragment, column_name, op_key, files_read, sample: None, recipe }];
    lease
}

#[test]
fn covered_parents_keep_their_children_but_refreshed_ones() {
    let s = spec();
    let binding = fg_logic::keys::binding(s.params.iter().map(|p| &p.1));
    let mine = fg_logic::keys::recipe_key(&s.op.op_key, &[], &binding);
    let mut reuse = Reuse::of(&lease(mine), &s);
    assert!(reuse.skip(FileId(5), "a"), "an expanded fragment's parent is not called");
    assert!(!reuse.skip(FileId(6), "b"), "a new fragment's is");
    let e = reuse.expanded(&s).expect("nothing failed");
    assert_eq!(
        (e.version, e.fragments, e.recipe),
        (9, vec![FileId(5), FileId(6)], mine),
        "both are expanded now"
    );
    reuse.failed = true;
    assert!(reuse.expanded(&s).is_none(), "a failed parent leaves its fragment unexpanded");
    let mut other = Reuse::of(&lease(Key([9; 16])), &s);
    assert!(!other.skip(FileId(5), "a"), "another recipe's expansion is not reused");
    let mut sliced = lease(mine);
    sliced.options.slice = vec![(s.op.op_key, vec!["a".into()])];
    let mut sliced = Reuse::of(&sliced, &s);
    assert!(!sliced.skip(FileId(5), "a") && sliced.skip(FileId(5), "b"), "a sliced refresh calls its ids");
    let mut kept = lease(fg_logic::keys::recipe_key(&Key([3; 16]), &[], &binding));
    kept.state.keeps = vec![(s.op.op_key, vec![Key([3; 16])])];
    assert!(Reuse::of(&kept, &s).skip(FileId(5), "a"), "keep= accepts the kept key's expansion");
}

#[test]
fn a_fragment_whose_read_column_moved_is_expanded_again() {
    let s = spec();
    let binding = fg_logic::keys::binding(s.params.iter().map(|p| &p.1));
    let mine = fg_logic::keys::recipe_key(&s.op.op_key, &[], &binding);
    let mut leaves = vec![];
    crate::stamp::leaves(&s.params, &mut leaves);
    let read = leaves[0].0.to_owned();
    let mut reuse = Reuse::of(&lease(mine), &s);
    reuse.moved(7, &[(FileId(5), "unread".into())]);
    reuse.moved(6, &[(FileId(5), read.clone())]);
    assert!(reuse.skip(FileId(5), "a"), "a column it does not read, or another version's move");
    reuse.moved(7, &[(FileId(5), read)]);
    assert!(!reuse.skip(FileId(5), "a"), "the values it read moved: its parents run again");
}

#[test]
fn a_redefined_read_column_reopens_its_expansion() {
    use fg_model::record::{Recipe, Time};
    let s = spec();
    let binding = fg_logic::keys::binding(s.params.iter().map(|p| &p.1));
    let mine = fg_logic::keys::recipe_key(&s.op.op_key, &[], &binding);
    let column_name = "x".to_owned(); // the column `spec` reads, computed on table 1
    let recipe = |k: u8| Recipe {
        table_id: TableId(1),
        column_name: column_name.clone(),
        op_key: Key([k; 16]),
        job: None,
        defined: Time(0),
        args: Default::default(),
        recipe: Key([k; 16]),
        removed: None,
    };
    let at = |expanded: Key, current: u8| {
        let mut lease = lease(expanded);
        lease.state.recipes = vec![recipe(current)];
        Reuse::of(&lease, &s).skip(FileId(5), "a")
    };
    let read = fg_logic::keys::recipe_at(mine, &[Key([4; 16])]);
    assert!(at(read, 4), "expanded under the current recipe of the column it reads");
    assert!(!at(read, 5), "that column redefined at the same Lance version: its parents run again");
    assert!(!at(mine, 4), "expanded before it was a computed column");
}

#[tokio::test]
async fn a_live_covered_fragment_is_never_opened_and_stays_expanded() {
    let s = spec();
    let binding = fg_logic::keys::binding(s.params.iter().map(|p| &p.1));
    let mine = fg_logic::keys::recipe_key(&s.op.op_key, &[], &binding);
    let t = fg_testkit::TempStore::default();
    let store = Store::new(std::sync::Arc::new(t.faults.clone()), &t.url).unwrap();
    let mut lease = lease(mine);
    lease.state.coverage[0].files_read = "v9".into(); // expanded at the lease's version: no diff
    lease.state.files = vec![fg_model::record::File {
        table_id: TableId(1),
        id: FileId(5),
        fragment: FileId(5),
        column_name: None,
        op_key: None,
        value_type: None,
        version: 9,
        rows: 3,
        tail_start: 0,
        tail_end: 0,
        size: 1,
        retired: None,
        extra: String::new(),
        span: String::new(),
    }];
    let reuse = Reuse::of(&lease, &s).diffed(&store, &lease, &s).await.unwrap();
    assert_eq!(reuse.skips(), [FileId(5)].into(), "the feed never opens the live covered fragment");
    let e = reuse.expanded(&s).expect("nothing failed");
    assert_eq!((e.version, e.fragments), (9, vec![FileId(5)]), "unread, it is expanded at 9");
    lease.options.refresh = vec![s.op.op_key];
    let refreshed = Reuse::of(&lease, &s).diffed(&store, &lease, &s).await.unwrap();
    assert!(refreshed.skips().is_empty(), "refresh= reads every parent");
    (lease.options.refresh, lease.state.files) = (vec![], vec![]);
    let gone = Reuse::of(&lease, &s).diffed(&store, &lease, &s).await.unwrap();
    assert!(gone.skips().is_empty(), "a fragment no longer live is not skipped");
    assert!(gone.expanded(&s).unwrap().fragments.is_empty(), "nor recorded again");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_fast_group_drains_without_waiting_for_commit_interval() {
    use crate::engine::{Driver, Event, Sink, drive};
    use crate::expand::{Expand, Spec};
    use crate::procs::Slots;
    use crate::publish::Publisher;
    use crate::upload::{Outbox, Window};
    use arrow_array::{ArrayRef, Int64Array, RecordBatch};
    use fg_link::{Carrier, Faults, pair};
    use fg_model::ids::GenId;
    use fg_model::wire::{Mark, Msg, Yield};
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::sync::mpsc;
    // 64 parents finish together (3 queue events each > (n+1)*AHEAD): drain stops early and must wake again.
    let (node, w) = pair(Carrier::Mem(Faults::default())).await.unwrap();
    tokio::spawn(async move {
        while let Some(s) = w.accept().await {
            tokio::spawn(async move {
                let Ok(Some(Msg::Call(c))) = s.recv().await else { return };
                let n = c.args.num_rows();
                let v: ArrayRef = Arc::new(Int64Array::from_iter_values(0..n as i64));
                let r: ArrayRef = Arc::new(arrow_array::UInt32Array::from_iter_values(0..n as u32));
                let body = RecordBatch::try_from_iter([("v", v), ("__fg_row", r)]).unwrap();
                drop(s.send(Msg::Yield(Yield { row: 0, read: vec![], body })).await);
                drop(s.send(Msg::Mark(Mark::End)).await);
            });
        }
    });
    let (st, input) = crate::cell::tests::rows(&(1..=100).map(|i| (5, i as u32, i)).collect::<Vec<_>>());
    let spec = Spec {
        name: "_o".into(),
        op: st.op,
        params: st.params,
        constants: vec![],
        id_field: "id".into(),
        over: TableId(1),
        rank: None,
        streams: vec![],
    };
    let expand = Expand::new(
        spec,
        (Slots::over(vec![node]), 1),
        None,
        Reuse::of(&lease(Key([0; 16])), &crate::reuse::tests::spec()),
    );
    let t = fg_testkit::TempStore::default();
    let store = Store::new(Arc::new(t.faults.clone()), &t.url).unwrap();
    let (nlink, coord) = pair(Carrier::Mem(Faults::default())).await.unwrap();
    let outbox = Outbox::new(Window::new(1 << 30), 1..99);
    let p = Publisher::new(GenId(1), TableId(2), nlink.open("publish").await.unwrap(), outbox.clone());
    let sink = Sink::new(store, p, mpsc::channel(64).0, Duration::from_secs(3600));
    let (events, feed) = mpsc::channel(8);
    events
        .send(Ok(Event { table: TableId(1), msg: Msg::Rows { batch: input, file: FileId(5) } }))
        .await
        .unwrap();
    drop(events);
    let drivers: Vec<Box<dyn Driver>> = vec![Box::new(expand)];
    let run =
        tokio::spawn(
            async move { drive(drivers, (feed, &[]), sink, (&outbox, Duration::from_secs(5))).await },
        );
    let s = coord.accept().await.unwrap();
    let done = tokio::time::timeout(Duration::from_secs(3), async {
        let mut count = 0usize;
        while count < 100 {
            if let Some(Msg::Part(p)) = s.recv().await.unwrap() {
                count += p
                    .parents
                    .iter()
                    .filter(|p| matches!(p.status, fg_model::wire::ParentStatus::Done(_)))
                    .count();
            }
        }
        count
    })
    .await;
    run.abort();
    assert_eq!(done.expect("all 100 parents publish without waiting for 3600s interval"), 100);
}

#[tokio::test]
async fn covered_cursor_skips_prefix_and_opens_only_appended_fragment() {
    use crate::engine::Driver;
    use crate::expand::Expand;
    use crate::procs::Slots;
    use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
    use fg_model::record::File;
    use fg_model::wire::{Mark, Msg};
    use fg_store::catalog::Catalog;
    use std::sync::Arc;
    use tokio::sync::mpsc;

    let s = spec();
    let binding = fg_logic::keys::binding(s.params.iter().map(|p| &p.1));
    let mine = fg_logic::keys::recipe_key(&s.op.op_key, &[], &binding);
    let tmp = fg_testkit::TempStore::default();
    let store = Store::new(Arc::new(tmp.faults.clone()), &tmp.url).unwrap();
    let catalog = Catalog::open(tmp.dir.path().join("c.sqlite").to_str().unwrap()).await.unwrap();
    let t_in = catalog.create_table("src").await.unwrap();
    let make_spec = || {
        let mut s = spec();
        s.over = t_in;
        s
    };
    let s = make_spec();

    // Commit ONLY fragment 201 to the store; fragments 1..=200 are already covered and never written.
    // If feed tries to open any of 1..=200, reading from the store would fail.
    let ids: ArrayRef = Arc::new(StringArray::from(vec!["p201"]));
    let pos: ArrayRef = Arc::new(Pos::to_arrow(&[Pos(vec![201])]));
    let x: ArrayRef = Arc::new(Int64Array::from(vec![201]));
    let batch = RecordBatch::try_from_iter([("_id", ids), ("_pos", pos), ("x", x)]).unwrap();
    let f201 = fg_store::tables::write_fragment(&store, t_in, FileId(201), &batch).await.unwrap();
    let change = fg_store::tables::Change { table: t_in, files: vec![f201], deletes: vec![], job: None };
    fg_store::tables::commit(&store, &catalog, &[change]).await.unwrap();
    let v = catalog.head(t_in).await.unwrap().unwrap();

    let n = 200u64;
    let fake_file = |id: u64| File {
        table_id: t_in,
        id: FileId(id),
        fragment: FileId(id),
        column_name: None,
        op_key: None,
        value_type: None,
        version: v,
        rows: 1,
        tail_start: 0,
        tail_end: 0,
        size: 1,
        retired: None,
        extra: String::new(),
        span: String::new(),
    };
    let cover = |id: u64| Coverage {
        table_id: t_in,
        fragment: FileId(id),
        column_name: s.name.clone(),
        op_key: s.op.op_key,
        files_read: format!("v{v}"),
        sample: None,
        recipe: mine,
    };

    let mut l = Lease::new(JobId(1), GenId(1), TableId(2), Work::Graph(vec![]), 0..1);
    l.lance = vec![(t_in, v)];
    l.heads = vec![("src".into(), t_in, Some(v))];
    l.state.files = (1..=n).map(fake_file).chain(catalog.files(t_in, v).await.unwrap()).collect();
    l.state.coverage = (1..=n).map(cover).collect();

    let reuse = Reuse::of(&l, &s).diffed(&store, &l, &s).await.unwrap();
    let live = crate::cutoff::live_fragments(&l.state.files, t_in);
    assert_eq!(reuse.cursor().hwm(), Some(FileId(n)), "HWM covers contiguous prefix 1..={n}");
    assert_eq!(reuse.cursor().first_uncovered_idx(&live), n as usize, "cursor jumps past prefix in O(log F)");
    assert_eq!(reuse.cursor().uncovered(&live), vec![FileId(201)], "only the appended fragment is uncovered");
    assert!(reuse.cursor().is_covered(FileId(1)) && reuse.cursor().is_covered(FileId(n)));
    assert!(!reuse.cursor().is_covered(FileId(201)));
    assert!(!reuse.short_circuits(&l, &s), "appended fragment needs work");

    let expand = Expand::new(make_spec(), (Slots::over(vec![]), 1), None, reuse);
    let drivers: Vec<Box<dyn Driver>> = vec![Box::new(expand)];
    let (_live_tx, live_rx) = mpsc::channel(1);
    let (mut events, _) =
        crate::feed::feed(store.clone(), &l, &drivers, (live_rx, false, None), tmp.dir.path()).unwrap();
    let mut opened = vec![];
    while let Some(ev) = events.recv().await {
        match ev.unwrap().msg {
            Msg::Rows { file, .. } => opened.push(file),
            Msg::Mark(Mark::End) => break,
            _ => {}
        }
    }
    assert_eq!(opened, vec![FileId(201)], "feed opened ONLY the 1 newly appended fragment");

    // Warm run: cover fragment 201 too -> 0 uncovered fragments, short-circuits without opening anything.
    l.state.coverage.push(cover(201));
    let warm = Reuse::of(&l, &s).diffed(&store, &l, &s).await.unwrap();
    assert_eq!(warm.cursor().hwm(), Some(FileId(201)));
    assert!(!warm.cursor().has_uncovered(&live));
    assert!(warm.short_circuits(&l, &s), "warm run with 0 uncovered fragments short-circuits");
    let expand = Expand::new(s, (Slots::over(vec![]), 1), None, warm);
    let drivers: Vec<Box<dyn Driver>> = vec![Box::new(expand)];
    let (_live_tx, live_rx) = mpsc::channel(1);
    let (mut events, _) =
        crate::feed::feed(store, &l, &drivers, (live_rx, false, None), tmp.dir.path()).unwrap();
    let mut warm_opened = vec![];
    while let Some(ev) = events.recv().await {
        match ev.unwrap().msg {
            Msg::Rows { file, .. } => warm_opened.push(file),
            Msg::Mark(Mark::End) => break,
            _ => {}
        }
    }
    assert!(warm_opened.is_empty(), "warm run opens 0 Lance fragments");
}

async fn run_cutoff_case(
    emit_p0: Vec<i64>,
    emit_p1: Vec<i64>,
) -> (Vec<(FileId, Vec<u32>)>, Vec<u64>, Vec<fg_model::wire::Msg>, Vec<Expanded>) {
    use crate::engine::{Driver, Event, Sink, drive};
    use crate::expand::Expand;
    use crate::procs::Slots;
    use crate::publish::Publisher;
    use crate::upload::{Outbox, Window};
    use arrow_array::{ArrayRef, FixedSizeBinaryArray, Int64Array, RecordBatch, StringArray};
    use fg_link::{Carrier, Faults, pair};
    use fg_model::wire::{Mark, Msg, Yield};
    use fg_store::catalog::Catalog;
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::sync::mpsc;

    let tmp = fg_testkit::TempStore::default();
    let store = Store::new(Arc::new(tmp.faults.clone()), &tmp.url).unwrap();
    let catalog = Catalog::open(tmp.dir.path().join("c.sqlite").to_str().unwrap()).await.unwrap();
    let out_table = catalog.create_table("children").await.unwrap();

    // Commit prior children from old op_key = Key([1; 16]):
    // parent 0 (pos [0]) -> [10, 20], parent 1 (pos [1]) -> [30].
    let old_call0 = Key([11; 16]);
    let old_call1 = Key([12; 16]);
    let stamps = [
        Some(keys::child_stamp(&old_call0, 0).0),
        Some(keys::child_stamp(&old_call0, 1).0),
        Some(keys::child_stamp(&old_call1, 0).0),
    ];
    let prior_rows = RecordBatch::try_from_iter([
        ("_id", Arc::new(StringArray::from(vec!["p0/0", "p0/1", "p1/0"])) as ArrayRef),
        ("_pos", Arc::new(Pos::to_arrow(&[Pos(vec![0, 0]), Pos(vec![0, 1]), Pos(vec![1, 0])])) as ArrayRef),
        ("_parent", Arc::new(StringArray::from(vec!["p0", "p0", "p1"])) as ArrayRef),
        (
            "__fg_h",
            Arc::new(FixedSizeBinaryArray::try_from_sparse_iter_with_size(stamps.into_iter(), 16).unwrap()),
        ),
        ("v", Arc::new(Int64Array::from(vec![10, 20, 30])) as ArrayRef),
    ])
    .unwrap();
    let f = fg_store::tables::write_fragment(&store, out_table, FileId(16), &prior_rows).await.unwrap();
    let change = fg_store::tables::Change { table: out_table, files: vec![f], deletes: vec![], job: None };
    fg_store::tables::commit(&store, &catalog, &[change]).await.unwrap();
    let out_v = catalog.head(out_table).await.unwrap().unwrap();

    // Worker for new op_key = Key([2; 16]): yields `emit_p0` for x=0 and `emit_p1` for x=1.
    let (node, worker) = pair(Carrier::Mem(Faults::default())).await.unwrap();
    tokio::spawn(async move {
        while let Some(s) = worker.accept().await {
            let (p0, p1) = (emit_p0.clone(), emit_p1.clone());
            tokio::spawn(async move {
                let Ok(Some(Msg::Call(c))) = s.recv().await else { return };
                let xs = c.args.column(0).as_primitive::<arrow_array::types::Int64Type>().values().to_vec();
                for (row, x) in xs.into_iter().enumerate() {
                    let vals = if x == 0 { &p0 } else { &p1 };
                    if !vals.is_empty() {
                        let v: ArrayRef = Arc::new(Int64Array::from(vals.clone()));
                        let body = RecordBatch::try_from_iter([("v", v)]).unwrap();
                        drop(s.send(Msg::Yield(Yield { row: row as u32, read: vec![], body })).await);
                    }
                }
                drop(s.send(Msg::Mark(Mark::End)).await);
            });
        }
    });

    // Two parents at pos [0] (x=0) and pos [1] (x=1) in fragment 5.
    let (mut st, input) = crate::cell::tests::rows(&[(5, 0, 0), (5, 1, 1)]);
    st.op.op_key = Key([2; 16]);
    let spec = Spec {
        name: "_o".into(),
        op: st.op,
        params: st.params,
        constants: vec![],
        id_field: "id".into(),
        over: TableId(1),
        rank: None,
        streams: vec![],
    };
    let mut l = Lease::new(JobId(1), GenId(1), out_table, Work::Graph(vec![]), 0..1);
    l.lance = vec![(TableId(1), 9), (out_table, out_v)];
    let reuse = Reuse::of(&l, &spec);
    let expand = Expand::new(spec, (Slots::over(vec![node]), 4), Some((out_table, out_v)), reuse);

    let (nlink, coord) = pair(Carrier::Mem(Faults::default())).await.unwrap();
    let outbox = Outbox::new(Window::new(1 << 30), 20..99);
    let p = Publisher::new(GenId(1), out_table, nlink.open("publish").await.unwrap(), outbox.clone());
    let (down_tx, mut down_rx) = mpsc::channel(64);
    let sink = Sink::new(store, p, down_tx, Duration::from_secs(3600));
    let (events, feed) = mpsc::channel(8);
    events
        .send(Ok(Event { table: TableId(1), msg: Msg::Rows { batch: input, file: FileId(5) } }))
        .await
        .unwrap();
    drop(events);

    let drivers: Vec<Box<dyn Driver>> = vec![Box::new(expand)];
    let run =
        tokio::spawn(
            async move { drive(drivers, (feed, &[]), sink, (&outbox, Duration::from_secs(5))).await },
        );
    let s = coord.accept().await.unwrap();
    let (mut voids, mut file_rows, mut expanded) = (vec![], vec![], vec![]);
    loop {
        let p = match s.recv().await.unwrap() {
            Some(Msg::Part(p)) => p,
            Some(_) => continue,
            None => break,
        };
        drop(s.send(Msg::Ack { seq: p.seq, ids: 0..0, blocks: 0..0, siblings: vec![] }).await);
        voids.extend(p.voids);
        file_rows.extend(p.files.iter().map(|f| f.rows));
        expanded.extend(p.expanded);
        if p.last.is_some() {
            break;
        }
    }
    run.await.unwrap().unwrap();
    let mut downstream = vec![];
    while let Some(msg) = down_rx.recv().await {
        if !matches!(msg, Msg::Mark(Mark::End)) {
            downstream.push(msg);
        }
    }
    (voids, file_rows, downstream, expanded)
}

#[tokio::test]
async fn one_to_n_early_cutoff_keeps_fragment_and_pos_when_new_op_key_emits_identical_children() {
    let (voids, file_rows, downstream, expanded) = run_cutoff_case(vec![10, 20], vec![30]).await;
    assert!(voids.is_empty(), "identical children produce 0 voids: {voids:?}");
    assert!(file_rows.is_empty(), "no redundant duplicate child fragment written: {file_rows:?}");
    assert!(downstream.is_empty(), "downstream sees 0 voids and 0 new rows: {downstream:?}");
    assert_eq!(expanded.len(), 1, "coverage updated for new op_key/recipe");
    assert_eq!(expanded[0].op_key, Key([2; 16]));
}

#[tokio::test]
async fn one_to_n_early_cutoff_voids_only_changed_parent_and_writes_new_rows() {
    use fg_model::wire::Msg;
    // Parent 0 emits identical [10, 20] (cut off); Parent 1 emits changed [99, 100] (voided & rewritten).
    let (voids, file_rows, downstream, expanded) = run_cutoff_case(vec![10, 20], vec![99, 100]).await;
    assert_eq!(voids, vec![(FileId(16), vec![2])], "only parent 1's old child row (offset 2) is voided");
    assert_eq!(file_rows, vec![2], "only parent 1's 2 new child rows are written");
    let down_voids: Vec<_> = downstream
        .iter()
        .filter_map(|m| if let Msg::Void(rs) = m { Some(rs.clone()) } else { None })
        .flatten()
        .collect();
    assert_eq!(down_voids, vec![PosRange::children(Pos(vec![1]))], "downstream void only for parent 1");
    let down_vals: Vec<i64> = downstream
        .iter()
        .filter_map(|m| if let Msg::Rows { batch, .. } = m { Some(batch) } else { None })
        .flat_map(|b| {
            b.column_by_name("v").unwrap().as_primitive::<arrow_array::types::Int64Type>().values().to_vec()
        })
        .collect();
    assert_eq!(down_vals, vec![99, 100], "downstream receives only parent 1's new child rows");
    assert_eq!(expanded[0].op_key, Key([2; 16]));
}
