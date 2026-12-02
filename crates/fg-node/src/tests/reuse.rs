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
