use super::*;
use crate::engine::tests::{cache, column, double, store, worker};
use crate::storage::{self, CellWriter, Ref};
use arrow_array::{ArrayRef, Int64Array, StringArray, UInt64Array, cast::AsArray, types::Int64Type};
use fg_link::Faults;
use fg_logic::ir::{OpSpec, Param};
use fg_model::formats::CellRun;
use fg_model::ids::{FileId, Pos, RowAddr};
use fg_model::record::Coverage;

/// Rows `(fragment, offset, x)` with `_id` `r<x>` and `_pos` `[x]`, and the stage `y = double(x)` under `Key([7; 16])`.
pub(crate) fn rows(rows: &[(u64, u32, i64)]) -> (Stage, RecordBatch) {
    let op = OpSpec::new("f", Key([7; 16]), "t", "f");
    let addr = rows.iter().map(|r| u64::from(RowAddr::new(FileId(r.0), r.1)));
    let addr: ArrayRef = Arc::new(UInt64Array::from_iter_values(addr));
    let id: ArrayRef = Arc::new(StringArray::from_iter_values(rows.iter().map(|r| format!("r{}", r.2))));
    let x: ArrayRef = Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.2)));
    let pos: ArrayRef = Arc::new(Pos::to_arrow(&rows.iter().map(|r| Pos(vec![r.2])).collect::<Vec<_>>()));
    let batch = RecordBatch::try_from_iter([(ADDR, addr), ("_id", id), ("_pos", pos), ("x", x)]).unwrap();
    (Stage::new("y", op, vec!["x".into()]), batch)
}

#[tokio::test]
async fn one_to_one_is_one_to_n_with_n_1() {
    let (st, input) = rows(&[(5, 3, 1), (5, 7, 2), (6, 0, 3)]);
    let d = column(st, vec![worker(&Faults::default(), double).await], store());
    let done = d.compute(input, (&Default::default(), &Default::default())).await.unwrap();
    let mut w = Writer::new("y", Key([7; 16]), [(FileId(5), 4), (FileId(6), 1)].into());
    assert!(w.push(&done).unwrap().is_empty(), "under 32 MiB");
    // Each cell sits at its parent row's address; a failed row is marked and has a record.
    let [(f5, _, false), (f6, _, false)] = &w.round().unwrap()[..] else { panic!("one run per fragment") };
    assert_eq!((f5.fragment, &f5.offsets[..]), (FileId(5), &[3, 7][..]));
    assert_eq!(f5.values.as_primitive::<Int64Type>().values(), &[2, 4]);
    assert_eq!((f6.fragment, &f6.offsets[..], &f6.failed[..]), (FileId(6), &[0][..], &[0][..]));
    w.push(&done).unwrap(); // fragment 5's other two rows: its fourth cell completes it
    let whole: Vec<bool> = w.round().unwrap().iter().map(|r| r.2).collect();
    assert_eq!(whole, [true, false], "fragment 6's one row failed");
    let errors = done.errors.unwrap();
    let text = |c: &str| errors.column_by_name(c).unwrap().as_string::<i32>().value(0).to_owned();
    let texts = ["_id", "column", "error_type", "message", "op"].map(text);
    assert_eq!(texts, ["r3", "y", "ValueError", "x is 3", "f"]);
}

#[tokio::test]
async fn coverage_before_probe() {
    let (mut st, input) = rows(&[(5, 0, 1), (5, 1, 2)]);
    let (t, f, k, r, y) = (TableId(1), FileId(5), Key([7; 16]), "f5".to_owned(), || "y".to_owned());
    let recipe = st.recipe();
    let c = Coverage {
        table_id: t,
        fragment: f,
        column_name: y(),
        op_key: k,
        files_read: r,
        sample: None,
        recipe,
    };
    st.coverage.push(c);
    // A cache run missing from the store: any probe fails.
    let mut missing = fg_model::record::File {
        table_id: TableId(1),
        id: FileId(40),
        fragment: FileId(4),
        column_name: Some("y".into()),
        op_key: Some(k),
        value_type: None,
        version: 1,
        rows: 1,
        tail_start: 0,
        tail_end: 64,
        size: 0,
        retired: None,
        extra: String::new(),
        span: String::new(),
    };
    (missing.id, missing.fragment) = (FileId(9), FileId(6));
    st.cache.push(missing);
    let d = column(st, vec![worker(&Faults::default(), |_| panic!("no call")).await], store());
    d.compute(input, (&Default::default(), &Default::default())).await.unwrap();
    assert!(
        d.compute(rows(&[(6, 0, 1)]).1, (&Default::default(), &Default::default())).await.is_err(),
        "an uncovered fragment is probed"
    );
}

#[tokio::test]
async fn hits_are_references_to_the_run_holding_the_value() {
    let ((mut st, input), store) = (rows(&[(5, 0, 1), (5, 1, 2)]), store());
    let keys = keys_of(&st, &input);
    let mut w = CellWriter::new("y", st.op.op_key);
    w.push(FileId(4), &[0], &keys[..1], &[], Arc::new(Int64Array::from(vec![2]))).unwrap();
    let run = w.round().unwrap().pop().unwrap();
    let f = storage::write_cell_run(&store, TableId(1), FileId(40), &run, &[]).await.unwrap();
    st.cache.push(cache(&f, run.op_key));
    let d = column(st, vec![worker(&Faults::default(), double).await], store);
    let done = d.compute(input, (&Default::default(), &Default::default())).await.unwrap();
    let mut w = Writer::new("y", Key([7; 16]), Default::default());
    w.push(&done).unwrap();
    let [(run, refs, _)] = &w.round().unwrap()[..] else { panic!("one run") };
    assert_eq!(run.values.as_primitive::<Int64Type>().values(), &[2, 4], "the hit's value is read");
    assert_eq!(refs.len(), 1);
    assert_eq!((refs[0].0, refs[0].1.table, refs[0].1.file, refs[0].1.row), (0, TableId(1), FileId(40), 0));
}

#[tokio::test]
async fn a_row_the_new_key_misses_hits_the_cell_of_a_kept_key() {
    let ((mut st, input), store, old) = (rows(&[(5, 0, 1), (5, 1, 2)]), store(), Key([6; 16]));
    let kept = crate::stamp::cell_keys(&old, &st.constants, (&st.params, &[]), &input, &Default::default());
    let mut w = CellWriter::new("y", old);
    w.push(FileId(4), &[0], &kept.unwrap()[..1], &[], Arc::new(Int64Array::from(vec![2]))).unwrap();
    let run = w.round().unwrap().pop().unwrap();
    let f = storage::write_cell_run(&store, TableId(1), FileId(40), &run, &[]).await.unwrap();
    st.keys.push(old);
    st.cache.push(cache(&f, old));
    let d = column(st, vec![worker(&Faults::default(), double).await], store);
    let done = d.compute(input, (&Default::default(), &Default::default())).await.unwrap();
    let mut w = Writer::new("y", Key([7; 16]), Default::default());
    w.push(&done).unwrap();
    let [(_, refs, _)] = &w.round().unwrap()[..] else { panic!("one run") };
    let hit = Ref { table: TableId(1), file: FileId(40), row: 0, edge: None };
    assert_eq!(refs.len(), 1);
    assert_eq!(
        (refs[0].0, refs[0].1.table, refs[0].1.file, refs[0].1.row),
        (0, hit.table, hit.file, hit.row),
        "keep= reuses the cells a partial run stored (no covered fragment)"
    );
}

#[tokio::test]
async fn a_hit_no_one_in_the_lease_reads_is_a_reference_never_read() {
    let ((mut st, input), store) = (rows(&[(5, 0, 1)]), store());
    let keys = keys_of(&st, &input);
    let mut w = CellWriter::new("y", st.op.op_key);
    w.push(FileId(4), &[0], &keys, &[], Arc::new(Int64Array::from(vec![2]))).unwrap();
    let run = w.round().unwrap().pop().unwrap();
    let f = storage::write_cell_run(&store, TableId(1), FileId(40), &run, &[]).await.unwrap();
    let mut file = cache(&f, run.op_key);
    let typed = arrow_schema::Field::new("y", arrow_schema::DataType::Int64, true);
    file.value_type = Some(serde_json::to_string(&typed).unwrap());
    st.cache.push(file);
    let d = column(st, vec![worker(&Faults::default(), |_| panic!("no call")).await], store);
    d.read_hits.store(false, std::sync::atomic::Ordering::Relaxed);
    let done = d.compute(input, (&Default::default(), &Default::default())).await.unwrap();
    let y = done.batch.column_by_name("y").unwrap();
    assert!(y.data_type() == &arrow_schema::DataType::Int64 && y.is_null(0), "a null of the run's type");
    assert!(d.hits.read.lock().unwrap().is_empty(), "its run is never read");
    assert_eq!(done.cells[0].3.map(|r| (r.table, r.file, r.row)), Some((TableId(1), FileId(40), 0)));
}

#[tokio::test]
async fn the_hit_cache_holds_runs_within_its_budget() {
    let ((mut st, input), store) = (rows(&[(5, 0, 1), (5, 1, 2)]), store());
    // Runs 40 and 41 each hold the cell of one row.
    let keys = keys_of(&st, &input);
    for (i, id) in [40, 41].into_iter().enumerate() {
        let run = CellRun {
            fragment: FileId(4),
            column: "y".into(),
            op_key: st.op.op_key,
            recipe: Default::default(),
            offsets: vec![0],
            keys: vec![keys[i]],
            failed: vec![],
            values: Arc::new(Int64Array::from(vec![2 * (i as i64 + 1)])),
            value_meta: Default::default(),
        };
        let f = storage::write_cell_run(&store, TableId(1), FileId(id), &run, &[]).await.unwrap();
        let mut file = cache(&f, run.op_key);
        file.id = FileId(id);
        st.cache.push(file);
    }
    let mut d = column(st, vec![worker(&Faults::default(), |_| panic!("no call")).await], store);
    d.hits.budget = 1;
    for (row, held) in [(0, 40), (1, 41)] {
        let y = d
            .compute(input.slice(row, 1), (&Default::default(), &Default::default()))
            .await
            .unwrap()
            .batch
            .column_by_name("y")
            .unwrap()
            .clone();
        assert_eq!(y.as_primitive::<Int64Type>().values(), &[2 * (row as i64 + 1)]);
        let cached: Vec<u64> = d.hits.read.lock().unwrap().iter().map(|r| r.0.0).collect();
        assert_eq!(cached, [held], "one run fits the budget");
    }
}

#[tokio::test]
async fn an_all_null_output_column_takes_the_computed_type() {
    let (st, input) = rows(&[(5, 0, 1)]);
    let y: ArrayRef = arrow_array::new_null_array(&arrow_schema::DataType::Null, 1);
    let mut fields: Vec<_> = input.schema().fields().iter().map(|f| (**f).clone()).collect();
    fields.push(arrow_schema::Field::new("y", arrow_schema::DataType::Null, true));
    let mut columns = input.columns().to_vec();
    columns.push(y);
    let input = RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(fields)), columns).unwrap();
    let d = column(st, vec![worker(&Faults::default(), double).await], store());
    let done = d.compute(input, (&Default::default(), &Default::default())).await.unwrap();
    assert_eq!(done.batch.column_by_name("y").unwrap().as_primitive::<Int64Type>().value(0), 2);
}

#[tokio::test]
async fn hits_never_cut_a_slice() {
    // Rows 1 and 2 hit; a row op starts at one row per call, so each miss ends a slice.
    let ((mut st, input), store) = (rows(&[(5, 0, 1), (5, 1, 2), (5, 2, 3), (5, 3, 4)]), store());
    let keys = keys_of(&st, &input);
    let mut w = CellWriter::new("y", st.op.op_key);
    w.push(FileId(4), &[0, 1], &keys[..2], &[], Arc::new(Int64Array::from(vec![2, 4]))).unwrap();
    let run = w.round().unwrap().pop().unwrap();
    let f = storage::write_cell_run(&store, TableId(1), FileId(40), &run, &[]).await.unwrap();
    st.cache.push(cache(&f, run.op_key));
    let d = column(st, vec![worker(&Faults::default(), |_| panic!("no call")).await], store);
    let cuts = |p: Probed, per: usize, n: usize| {
        let (mut at, mut got) = (0, vec![]);
        while at < n {
            let (r, p) = p.cut(at, per, n);
            at = r.end;
            got.push((r, p.open, p.hits.iter().map(Option::is_some).collect::<Vec<_>>()));
        }
        got
    };
    let got = cuts(d.probed(&input).await.unwrap(), d.per_call(), 4);
    let want = [(0..3, vec![0, 1, 2], vec![true, true, false]), (3..4, vec![0], vec![false])];
    assert_eq!(got, want, "a slice per miss, hits ride along; each carries its part of one probe");
    let got = cuts(d.probed(&input.slice(0, 2)).await.unwrap(), 1, 2);
    assert_eq!(got, [(0..2, vec![0, 1], vec![true, true])], "a batch of hits is one slice");
}

#[test]
fn a_fragment_s_cells_committed_out_of_order_sort_into_one_run() {
    let run = |offsets: Vec<u32>, values: Vec<i64>| CellRun {
        fragment: FileId(1),
        column: "y".into(),
        op_key: Key([7; 16]),
        recipe: Key([7; 16]),
        offsets,
        keys: values.iter().map(|v| Key([*v as u8; 16])).collect(),
        failed: vec![],
        values: Arc::new(Int64Array::from(values)),
        value_meta: Default::default(),
    };
    let (sorted, refs, _) = crate::reuse::sorted((
        run(vec![4, 1, 3], vec![40, 10, 30]),
        vec![(0, Ref { table: TableId(1), file: FileId(9), row: 0, edge: None })],
        false,
    ))
    .unwrap();
    assert_eq!(
        (sorted.offsets, sorted.keys, refs[0].0),
        (vec![1, 3, 4], run(vec![], vec![10, 30, 40]).keys, 2)
    );
    assert_eq!(sorted.values.as_primitive::<Int64Type>().values(), &[10, 30, 40], "entries in offset order");
}

#[tokio::test]
async fn a_covered_row_whose_input_was_computed_again_is_computed_again() {
    let (st, input) = rows(&[(5, 0, 1), (5, 1, 2)]);
    let mut d = column(st, vec![worker(&Faults::default(), double).await], store());
    d.covered.insert(FileId(5));
    let (none, fresh) = (BTreeSet::new(), BTreeSet::from([1]));
    let done = d.compute(input.clone(), (&none, &none)).await.unwrap();
    assert!(done.computed.is_empty(), "a covered fragment's rows are skipped");
    let done = d.compute(input, (&none, &fresh)).await.unwrap();
    assert_eq!(done.computed, [1], "but a row an earlier stage of the slice computed again");
}

#[tokio::test(flavor = "multi_thread")]
async fn slices_send_their_calls_in_order() {
    // A worker serving calls one by one as they arrive, as a sync process does; x = 17 holds
    // until `go`, so a later row sent ahead of an earlier one would hold that one back. Calls
    // take 30 ms, too slow to grow past one row each.
    let (node, w) = fg_link::pair(fg_link::Carrier::Mem(Faults::default())).await.unwrap();
    let (go, gate) = (Arc::new(tokio::sync::Notify::new()), std::sync::Mutex::new(()));
    let held = go.clone();
    tokio::spawn(async move {
        let _serial = gate;
        while let Some(s) = w.accept().await {
            let Ok(Some(Msg::Call(c))) = s.recv().await else { continue };
            let xs = c.args.column(0).as_primitive::<Int64Type>().values().to_vec();
            tokio::time::sleep(std::time::Duration::from_millis(30)).await;
            if xs.contains(&17) {
                held.notified().await;
            }
            drop(s.send(double(&xs)).await);
            drop(s.send(Msg::Mark(fg_model::wire::Mark::End)).await);
        }
    });
    let (st, batch) = rows(&(0..10).map(|i| (5, i as u32, 10 + i)).collect::<Vec<_>>());
    let (tx, mut out, _c, _) = crate::engine::tests::start(vec![(st, vec![node])], store()).await;
    tx.send(Msg::Rows { batch, file: FileId(5) }).await.unwrap();
    let mut ahead = vec![];
    while ahead.len() < 7 {
        let next =
            tokio::time::timeout(std::time::Duration::from_secs(5), crate::engine::tests::next(&mut out));
        let Ok(rows) = next.await else { break };
        ahead.extend(rows);
    }
    assert_eq!(ahead, (10..17).collect::<Vec<_>>(), "the rows before the held one go out");
    go.notify_one();
}

#[tokio::test(flavor = "multi_thread")]
async fn a_plain_row_op_grows_its_calls_to_1024_rows() {
    // 10k rows in 10 batches; calls start at one row and double while quick, up to 1024.
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = calls.clone();
    let f = move |x: &[i64]| (counted.fetch_add(1, std::sync::atomic::Ordering::Relaxed), double(x)).1;
    let mut batches = (0..10)
        .map(|b| rows(&(0..1000).map(|i| (5, b * 1000 + i, 10 + (b * 1000 + i) as i64)).collect::<Vec<_>>()));
    let (st, first) = batches.next().unwrap();
    let (tx, mut out, _c, _) =
        crate::engine::tests::start(vec![(st, vec![worker(&Faults::default(), f).await])], store()).await;
    for batch in std::iter::once(first).chain(batches.map(|b| b.1)) {
        tx.send(Msg::Rows { batch, file: FileId(5) }).await.unwrap();
    }
    let mut got = 0;
    while got < 10_000 {
        got += tokio::time::timeout(std::time::Duration::from_secs(20), crate::engine::tests::next(&mut out))
            .await
            .expect("all rows out")
            .len();
    }
    let calls = calls.load(std::sync::atomic::Ordering::Relaxed);
    // 10k/1024 full calls, about log2(1024) while growing, and the first calls already in flight.
    assert!(calls <= 10_000 / 1024 + 10 + 8, "{calls} calls for 10k rows");
}

#[tokio::test]
async fn only_hits_a_later_stage_reads_a_field_of_are_read() {
    let ((y, _), store) = (rows(&[(5, 0, 1)]), store());
    let z = Stage::new("z", OpSpec::new("g", Key([8; 16]), "t", "g"), vec!["y".into()]);
    let mut a = Stage::new("a", OpSpec::new("h", Key([9; 16]), "t", "h"), vec![]);
    a.params = vec![("p".into(), Param::Column { column: "z".into(), fields: vec!["f".into()] })];
    let w = |st| async { column(st, vec![worker(&Faults::default(), double).await], store.clone()) };
    let cell = Cell::new(TableId(1), vec![w(y).await, w(z).await, w(a).await], &Default::default());
    let read: Vec<bool> = cell.shared().columns.iter().map(|c| c.read_hits.load(Relaxed)).collect();
    assert_eq!(read, [false, true, false], "z keys from y's value keys; a reads a field of z");
}

#[tokio::test]
async fn a_later_stage_keys_from_stored_value_keys_and_reads_values_only_to_call() {
    let ((mut y, input), store) = (rows(&[(5, 0, 1)]), store());
    let keys = keys_of(&y, &input);
    let mut w = CellWriter::new("y", y.op.op_key);
    w.push(FileId(4), &[0], &keys, &[], Arc::new(Int64Array::from(vec![2]))).unwrap();
    let run = w.round().unwrap().pop().unwrap();
    let f = storage::write_cell_run(&store, TableId(1), FileId(40), &run, &[]).await.unwrap();
    let mut file = cache(&f, run.op_key);
    let typed = arrow_schema::Field::new("y", arrow_schema::DataType::Int64, true);
    (file.value_type, file.size) = (Some(serde_json::to_string(&typed).unwrap()), f.size);
    y.cache.push(file);
    let z = Stage::new("z", OpSpec::new("g", Key([8; 16]), "t", "g"), vec!["y".into()]);
    let y = column(y, vec![worker(&Faults::default(), |_| panic!("y is a hit")).await], store.clone());
    let z = column(z, vec![worker(&Faults::default(), double).await], store);
    let cell = Cell::new(TableId(1), vec![y, z], &Default::default());
    let done = cell.shared().compute(input, None).await.unwrap();
    let z = done[1].batch.column_by_name("z").unwrap().as_primitive::<Int64Type>().values().to_vec();
    assert_eq!(z, [4], "z's miss called on y's stored value, read for the call");
    // z's key is the one a run that computed y would give it.
    let real = done[1].batch.clone();
    let st = &cell.shared().columns[1].stage;
    let again = keys_of(st, &real);
    assert_eq!(done[1].cells[0].1, again[0], "value keys stored equal value keys hashed");
    // With z cached too, nothing is read: z keys from y's stored value key and hits.
    let mut w = CellWriter::new("z", Key([8; 16]));
    w.push(FileId(4), &[0], &again, &[], Arc::new(Int64Array::from(vec![4]))).unwrap();
    let run = w.round().unwrap().pop().unwrap();
    let f = storage::write_cell_run(&store_of(&cell), TableId(1), FileId(41), &run, &[]).await.unwrap();
    let (mut y, mut z) =
        (rows(&[(5, 0, 1)]).0, Stage::new("z", OpSpec::new("g", Key([8; 16]), "t", "g"), vec!["y".into()]));
    y.cache = cell.shared().columns[0].stage.cache.clone();
    let mut file = cache(&f, run.op_key);
    (file.id, file.value_type, file.size) =
        (FileId(41), Some(serde_json::to_string(&typed).unwrap()), f.size);
    z.cache.push(file);
    let s = store_of(&cell);
    let no = |n: &'static str| async move {
        vec![worker(&Faults::default(), move |_| panic!("{n} is a hit")).await]
    };
    let cell = Cell::new(
        TableId(1),
        vec![column(y, no("y").await, s.clone()), column(z, no("z").await, s)],
        &Default::default(),
    );
    let done = cell.shared().compute(rows(&[(5, 0, 1)]).1, None).await.unwrap();
    assert!(done[1].cells[0].3.is_some(), "z is a hit");
    assert!(cell.shared().columns.iter().all(|c| c.hits.read.lock().unwrap().is_empty()), "nothing read");
}

#[tokio::test]
async fn gpu_stage_parks_slot_between_sequential_columns() {
    let exe = std::env::current_exe().unwrap().display().to_string();
    let argv = vec![
        exe,
        "--exact".into(),
        "procs::tests::spawn_sets_session_deathsig_and_oom_score".into(),
        "--test-threads=1".into(),
    ];
    let procs = Arc::new(
        crate::procs::Procs::new(
            vec![crate::procs::Launcher { lang: "t".into(), argv }],
            std::time::Duration::ZERO,
        )
        .unwrap(),
    );
    let gpu_launch = crate::env::Launch { gpu: true, ..Default::default() };
    let w_gpu = procs.take_in("t", &gpu_launch).await.unwrap();
    let w_cpu = procs.take_in("t", &crate::env::Launch::default()).await.unwrap();
    let gpu_pid = w_gpu.pid();
    let cpu_pid = w_cpu.pid();

    let (mut y, input) = rows(&[(5, 0, 1)]);
    y.op.exec.profile = Some("gpu".into());
    // Cover both stages so compute() exercises the post-stage park path without invoking the echo helper.
    let mut z = Stage::new("z", OpSpec::new("g", Key([8; 16]), "t", "g"), vec!["x".into()]);
    for st in [&mut y, &mut z] {
        st.coverage.push(Coverage {
            table_id: TableId(1),
            fragment: FileId(5),
            column_name: st.column.clone(),
            op_key: st.op.op_key,
            files_read: "f5".into(),
            sample: None,
            recipe: st.recipe(),
        });
    }
    let slots_gpu =
        crate::slots::Slots::start(vec![w_gpu], Box::new(|| unreachable!())).pooled(procs.clone());
    let slots_cpu =
        crate::slots::Slots::start(vec![w_cpu], Box::new(|| unreachable!())).pooled(procs.clone());
    let s = store();
    let cell = Cell::new(
        TableId(1),
        vec![Column::new(y, s.clone(), slots_gpu), Column::new(z, s, slots_cpu)],
        &Default::default(),
    );
    cell.shared().compute(input, None).await.unwrap();
    // GPU slot was parked into `procs` so `reap()` evicts it; CPU slot stayed attached.
    procs.reap().await;
    let remaining: Vec<u32> = procs.tags().into_iter().map(|t| t.pid).collect();
    assert!(!remaining.contains(&gpu_pid), "idle GPU worker must be parked and evicted by reap()");
    assert!(remaining.contains(&cpu_pid), "CPU worker in 2-column lease stays attached");
    for c in &cell.shared().columns {
        c.slots.give_back().await;
    }
    procs.reap().await;
}

fn store_of(cell: &Cell) -> fg_store::objstore::Store {
    cell.shared().columns[0].store.clone()
}

fn keys_of(st: &crate::stages::Stage, batch: &RecordBatch) -> Vec<Key> {
    crate::stamp::cell_keys(&st.op.op_key, &st.constants, (&st.params, &[]), batch, &Default::default())
        .unwrap()
}

impl Column<'_> {
    /// Computes the stage over `batch` but rows in `skip`, whose inputs failed: they get no
    /// call, no cell and no failure record. Rows in `fresh` (an earlier stage computed what they
    /// read) are probed even when their fragment is covered.
    pub(crate) async fn compute(
        &self,
        batch: RecordBatch,
        (skip, fresh): (&BTreeSet<usize>, &BTreeSet<usize>),
    ) -> Result<Computed> {
        let probed = self.probe(&batch, fresh, &Default::default()).await?;
        self.computed(batch, skip, probed, (None, None)).await
    }
}
