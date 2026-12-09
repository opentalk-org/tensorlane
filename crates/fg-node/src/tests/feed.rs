use super::*;
use crate::calls::{Split, calls, start};
use crate::cell::Cell;
use crate::stages::Stage;
use arrow_array::{ArrayRef, Int64Array, StringArray};
use fg_logic::ir::{GraphSpec, OpSpec};
use fg_logic::ir::{LeaseIr, Name, Node, Param};
use fg_model::ids::Key;
use fg_model::ids::{GenId, JobId};
use fg_model::record::ChainKind;
use fg_model::wire::{Mark, Work};
use fg_store::commit::StoreCatalog;
use std::{sync::Arc, time::Duration};

pub(crate) fn rows(ids: &[&str], pos: &[i64]) -> RecordBatch {
    with_x(ids, pos, pos.iter().map(|p| Some(*p)).collect())
}

/// Rows with `x` given (NULL: no cell yet).
fn with_x(ids: &[&str], pos: &[i64], x: Vec<Option<i64>>) -> RecordBatch {
    let id: ArrayRef = Arc::new(StringArray::from(ids.to_vec()));
    let pos: ArrayRef = Arc::new(Pos::to_arrow(&pos.iter().map(|p| Pos(vec![*p])).collect::<Vec<_>>()));
    let x: ArrayRef = Arc::new(Int64Array::from(x));
    RecordBatch::try_from_iter([("_id", id), ("_pos", pos), ("x", x.clone()), ("unread", x)]).unwrap()
}

/// Tables `names`, each committed as rows a, b at positions 1, 2 (`x` NULL at 2), and a lease
/// reading them live, the `i`th written by writer `5 + i`.
pub(crate) async fn committed(names: &[&str]) -> (fg_testkit::TempStore, Store, Lease) {
    let s = fg_testkit::TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let catalog = StoreCatalog::open(s.dir.path().join("c.sqlite").to_str().unwrap()).await.unwrap();
    let ir = LeaseIr { graph: GraphSpec::default(), run: vec![], read: vec![] };
    let mut lease = Lease::new(JobId(1), GenId(1), TableId(99), Work::Graph(ir.encode()), 1..9);
    for (i, name) in names.iter().enumerate() {
        let t = TableId(i as u64 + 1);
        let committed = with_x(&["a", "b"], &[1, 2], vec![Some(1), None]);
        let (rec, v) =
            crate::storage::commit_fragment(&store, &catalog, t, FileId(16 + i as u64 * 10), &committed)
                .await
                .unwrap();
        lease.heads.push((name.to_string(), t, Some(v)));
        lease.state.files.push(rec);
        let producers = vec![(GenId(5 + i as u64), String::new())];
        lease.inputs.push(fg_model::lease::LiveInput { table: t, ordered: true, producers });
    }
    lease.table = lease.inputs[0].table;
    (s, store, lease)
}

/// A Cell lease over `committed(["t"])`, whose live edge writer 5 writes.
async fn cell_feed() -> (fg_testkit::TempStore, Store, Lease, Vec<Box<dyn Driver>>) {
    let (s, store, lease) = committed(&["t"]).await;
    let op = OpSpec::new("f", Key([7; 16]), "t", "f");
    let column = crate::engine::tests::column(Stage::new("y", op, vec!["x".into()]), vec![], store.clone());
    let drivers: Vec<Box<dyn Driver>> =
        vec![Box::new(Cell::new(lease.table, vec![column], &Default::default()))];
    (s, store, lease, drivers)
}

pub(crate) fn pos_values(pos: &dyn arrow_array::Array) -> Vec<i64> {
    Pos::from_arrow(pos.as_list::<i32>()).unwrap().into_iter().map(|p| p.0[0]).collect()
}

#[tokio::test]
async fn feed_reads_committed_then_live_overlaying_cells_at_or_below_cursor() {
    let (_s, store, lease, drivers) = cell_feed().await;
    let t = lease.table;
    let (live, input) = mpsc::channel(8);
    let (mut events, _) = feed(store.clone(), &lease, &drivers, (input, false, None), _s.dir.path()).unwrap();
    // Writer 5 sends the cell of 2 (read already, x NULL: it waits for it) and the new row 3.
    let cells = with_x(&["b", "c"], &[2, 3], vec![Some(20), Some(3)]);
    let cells = Msg::Rows { batch: cells, file: FileId(17) };
    live.send((GenId(5), Some(lease.table), cells, None)).await.unwrap();
    live.send((GenId(5), Some(lease.table), Msg::Mark(Mark::End), None)).await.unwrap();
    drop(live);
    let (mut seen, mut marks) = (vec![], vec![]);
    while let Some(ev) = events.recv().await {
        let ev = ev.unwrap();
        assert_eq!(ev.table, t);
        match ev.msg {
            Msg::Rows { batch, file } => {
                assert!(batch.column_by_name(crate::cell::ADDR).is_some() || file == FileId(17));
                assert!(batch.column_by_name("unread").is_none(), "only the columns the drivers read");
                let x = batch["x"].as_primitive::<arrow_array::types::Int64Type>().iter();
                let pos = pos_values(batch.column_by_name("_pos").unwrap().as_ref()).into_iter();
                seen.extend(pos.zip(x).map(|(p, x)| (p, x, file.0)));
            }
            msg => marks.push(msg),
        }
    }
    let want = [(1, Some(1), 16), (2, Some(20), 16), (3, Some(3), 17)];
    assert_eq!(seen, want, "a row read already takes its live cells; no position is read twice");
    let advanced = |p| Msg::Mark(Mark::Advanced(Pos(vec![p])));
    assert_eq!(marks, [advanced(2), advanced(3), Msg::Mark(Mark::End)], "a Cell lease passes positions on");
    let spec = InputSpec { table: t, ordered: true, columns: vec!["x".into()] };
    let hashed = listed(&spec).is_some_and(|c| c.contains("__fg_h"));
    assert!(hashed, "chains hash the row stamps of listed reads");
    let pass: Vec<Msg> = Rescan::new(store, Arc::new(lease), &spec, true).pass().try_collect().await.unwrap();
    assert!(matches!(&pass[..], [Msg::Rows { .. }, Msg::Mark(Mark::End)]), "a second pass from the start");
}

#[test]
fn chain_calls_key_by_their_streams_and_constants() {
    let (op, constants) = (OpSpec::new("train", Key([3; 16]), "t", "train"), Key([4; 16]));
    let params: std::collections::BTreeMap<_, _> =
        [("rows".to_owned(), Param::Stream { table: "t".into(), column: None, fields: vec![] })].into();
    let (value, rows) = (Name::Value("model".into()), Name::Rows("out".into()));
    let mut g = GraphSpec::default();
    g.nodes.insert(value.clone(), Node::Value { op: op.clone(), params: params.clone(), constants });
    let id_field = String::new();
    g.nodes.insert(rows.clone(), Node::Rows { op, params, constants, over: None, id_field, by: None });
    let mut ir = LeaseIr { graph: g, run: vec![value], read: vec![] };
    let mut lease = Lease::new(JobId(1), GenId(1), TableId(9), Work::Graph(ir.encode()), 1..9);
    lease.heads = vec![("t".into(), TableId(1), Some(5))];
    let [(spec, key, Split::One, _, _)] = &calls(&lease, &ir).unwrap()[..] else { panic!("one Range call") };
    let streams: Vec<_> = spec.streams.iter().map(|s| (s.param.as_str(), s.id)).collect();
    assert_eq!((streams, spec.kind, spec.read_version), (vec![("rows", TableId(1))], ChainKind::Stream, 5));
    let stream_key = fg_logic::keys::stream_key(TableId(1), None);
    let call = fg_logic::keys::cell_key(&Key([3; 16]), &[4; 16], &[stream_key]);
    assert_eq!(*key, call);
    let stored = fg_model::wire::ChainStart { call_key: call, block: 7, from: 3, links: vec![] };
    (lease.state.chains, lease.blocks) = (vec![stored], 1..2);
    let starts = (start(&lease, call, 1).block, start(&lease, Key([1; 16]), 1).block);
    assert_eq!(starts, (7, 1), "a stored start, else fresh");
    // `count=2`, the op's worker count: the lease of a stream call runs all its ranks, keyed by group.
    let ops = vec![fg_model::rpc::Listing { op: "train".into(), graph: None }];
    let (name, memory, hosts, env) = (String::new(), String::new(), vec![], None);
    let w =
        fg_model::rpc::WorkerDef { name, ops, env, cpu: 1.0, gpu: 0.0, vram: None, memory, count: 2, hosts };
    (lease.env.workers, ir.run) = (vec![w], vec![rows]);
    lease.heads.push(("out".into(), TableId(2), None));
    let [(spec, key, Split::Ranks(2), _, _)] = &calls(&lease, &ir).unwrap()[..] else { panic!("2 ranks") };
    assert_eq!((*key, spec.kind), (fg_logic::keys::group_key(&call, 2), ChainKind::Group));
    assert_eq!(spec.value.as_deref(), Some("out"), "a group's return (rank 0's) is its table's .result");
    // `keep=` old code: the group continues under the old key its ranks' chains are stored by.
    let old = fg_logic::keys::cell_key(&Key([5; 16]), &[4; 16], &[stream_key]);
    let rank1 = fg_logic::keys::bucket_key(&fg_logic::keys::group_key(&old, 2), 1);
    lease.state.keeps = vec![(Key([3; 16]), vec![Key([5; 16])])];
    lease.state.chains =
        vec![fg_model::wire::ChainStart { call_key: rank1, ..lease.state.chains[0].clone() }];
    let [(_, key, Split::Ranks(2), _, _)] = &calls(&lease, &ir).unwrap()[..] else { panic!("2 ranks") };
    assert_eq!(*key, fg_logic::keys::group_key(&old, 2), "a kept group's ranks continue");
    // A loop of two tables, each read by the other's op: its key hashes only its outside inputs.
    let (op, mut g) = (OpSpec::new("train", Key([3; 16]), "t", "train"), GraphSpec::default());
    for (out, reads) in [("a", "b"), ("b", "a")] {
        let params = [("rows".into(), Param::Stream { table: reads.into(), column: None, fields: vec![] })];
        let (op, params, id_field) = (op.clone(), params.into(), String::new());
        g.nodes.insert(
            Name::Rows(out.into()),
            Node::Rows { op, params, constants, over: None, id_field, by: None },
        );
    }
    let ir = LeaseIr { graph: g, run: vec![Name::Rows("a".into()), Name::Rows("b".into())], read: vec![] };
    let mut lease = Lease::new(JobId(1), GenId(1), TableId(1), Work::Graph(ir.encode()), 1..9);
    lease.heads = vec![("a".into(), TableId(1), None), ("b".into(), TableId(2), None)];
    let keys: Vec<(Key, ChainKind)> = calls(&lease, &ir).unwrap().iter().map(|c| (c.1, c.0.kind)).collect();
    let member = |t: &str| Key::derive(fg_model::ids::Domain::Cell, &[b"loop member", t.as_bytes()]);
    let call = |t| (fg_logic::keys::cell_key(&Key([3; 16]), &[4; 16], &[member(t)]), ChainKind::Loop);
    assert_eq!(keys, [call("a"), call("b")], "a key per member, by name, through SQL alike");
}

#[tokio::test]
async fn ordered_reads_merge_fragments_by_position() {
    // Fragment 17 holds rows re-inserted at old positions (an update) between those of 16.
    let frag =
        |f: u64, pos: &[i64]| futures::stream::iter([Ok((FileId(f), rows(&vec!["r"; pos.len()], pos)))]);
    let read = merge::by_pos(vec![frag(16, &[1, 2, 4, 6]).boxed(), frag(17, &[3, 5]).boxed()]);
    let read: Vec<(FileId, RecordBatch)> = read.try_collect().await.unwrap();
    let seen: Vec<_> =
        read.iter().flat_map(|(f, b)| pos_values(b["_pos"].as_ref()).into_iter().map(|p| (p, f.0))).collect();
    assert_eq!(seen, [(1, 16), (2, 16), (3, 17), (4, 16), (5, 17), (6, 16)]);
    assert_eq!(read.len(), 5, "runs below the other fragment's next position go as one slice");
}

/// The positions of the next events of a live merge, up to a quiet `ms`, and whether it ended.
pub(crate) async fn released(events: &mut mpsc::Receiver<Result<Event>>, ms: u64) -> (Vec<i64>, bool) {
    let mut seen = vec![];
    while let Ok(ev) = tokio::time::timeout(std::time::Duration::from_millis(ms), events.recv()).await {
        match ev.expect("the merge never stops before its writers end").unwrap().msg {
            Msg::Rows { batch, .. } => seen.extend(pos_values(batch["_pos"].as_ref())),
            Msg::Mark(Mark::End) => return (seen, true),
            _ => {}
        }
    }
    (seen, false)
}

#[tokio::test]
async fn a_read_row_waits_until_its_writers_pass_it() {
    let (_s, store, lease, drivers) = cell_feed().await;
    let (live, input) = mpsc::channel(8);
    let (mut events, _) = feed(store, &lease, &drivers, (input, false, None), _s.dir.path()).unwrap();
    assert_eq!(released(&mut events, 200).await, (vec![], false), "writer 5 may still send a cell of 1 or 2");
    live.send((GenId(5), Some(lease.table), Msg::Mark(Mark::Advanced(Pos(vec![1]))), None)).await.unwrap();
    let b = Msg::Rows { batch: with_x(&["b"], &[2], vec![None]), file: FileId(17) };
    live.send((GenId(5), Some(lease.table), b, None)).await.unwrap();
    live.send((GenId(5), Some(lease.table), Msg::Mark(Mark::End), None)).await.unwrap();
    // A NULL a writer sends (a failed call) leaves the read value; the batch goes whole.
    assert_eq!(released(&mut events, 2000).await, (vec![1, 2], true));
}

#[tokio::test]
async fn a_read_row_waits_for_a_writer_granted_after_the_reader() {
    let (_s, store, mut lease, drivers) = cell_feed().await;
    lease.inputs[0].producers.clear(); // the reader was granted first: its writer comes by `Push`
    let (live, input) = mpsc::channel(8);
    let (mut events, _) = feed(store, &lease, &drivers, (input, false, None), _s.dir.path()).unwrap();
    assert_eq!(released(&mut events, 200).await, (vec![], false), "a live edge has a writer to come");
    let push = fg_model::wire::Push { table: lease.table, writer: GenId(5) };
    live.send((GenId(5), Some(lease.table), Msg::Push(push), None)).await.unwrap();
    live.send((GenId(5), Some(lease.table), Msg::Mark(Mark::End), None)).await.unwrap();
    assert_eq!(released(&mut events, 2000).await, (vec![1, 2], true));
}

#[tokio::test]
async fn a_writer_far_ahead_of_a_held_read_holds_only_its_edge_credit() {
    let (_s, store, lease, drivers) = cell_feed().await;
    let (live, input) = mpsc::channel(1);
    let (mut events, _) = feed(store, &lease, &drivers, (input, false, None), _s.dir.path()).unwrap();
    let (writer, reader) = fg_link::pair(fg_link::Carrier::Mem(Default::default())).await.unwrap();
    let (edge, table, ten) = (writer.open("edge").await.unwrap(), lease.table, Duration::from_secs(10));
    let theirs = reader.accept().await.unwrap();
    // Nobody reads the feed: the writer's 500 new rows still go in, each passed on with its edge
    // credit owed, as the edge's reader (`serve::edge`) does.
    let msgs = (3..503).map(|p| Msg::Rows { batch: rows(&["n"], &[p]), file: FileId(17) });
    let sent = async {
        for msg in msgs.chain([Msg::Mark(Mark::End)]) {
            edge.send(msg).await.unwrap();
            let (msg, owed) = theirs.recv_owed().await.unwrap().unwrap();
            live.send((GenId(5), Some(table), msg, Some(owed))).await.unwrap();
        }
    };
    tokio::time::timeout(ten, sent).await.expect("the feed takes them while nobody reads it");
    let back = async || {
        while edge.credit() < fg_link::STREAM_CREDIT {
            tokio::task::yield_now().await;
        }
    };
    assert!(tokio::time::timeout(Duration::from_millis(300), back()).await.is_err(), "held, they keep it");
    assert_eq!(released(&mut events, 2000).await, ((1..503).collect(), true), "held, then live, in order");
    tokio::time::timeout(ten, back()).await.expect("read, they give their credit back");
}

/// Reads `tables` in `_pos` order, as a join view does; the feed is read without it.
struct Joined(Vec<TableId>);

impl Driver for Joined {
    fn inputs(&self) -> Vec<InputSpec> {
        self.0.iter().map(|&table| InputSpec { table, ordered: true, columns: vec![] }).collect()
    }
    fn event<'a>(
        &'a mut self,
        _: Event,
        _: &'a mut crate::engine::Sink,
    ) -> futures::future::BoxFuture<'a, Result<()>> {
        unreachable!("not driven")
    }
    fn round<'a>(&'a mut self, _: &'a mut crate::engine::Sink) -> futures::future::BoxFuture<'a, Result<()>> {
        unreachable!("not driven")
    }
    fn finish<'a>(
        &'a mut self,
        _: &'a mut crate::engine::Sink,
    ) -> futures::future::BoxFuture<'a, Result<()>> {
        unreachable!("not driven")
    }
}

#[tokio::test]
async fn every_live_side_of_a_join_waits_for_its_cells() {
    let (_s, store, lease) = committed(&["t", "s"]).await;
    let (t, s) = (lease.inputs[0].table, lease.inputs[1].table);
    let drivers: Vec<Box<dyn Driver>> = vec![Box::new(Joined(vec![t, s]))];
    let (live, input) = mpsc::channel(8);
    let (mut events, _) = feed(store, &lease, &drivers, (input, false, None), _s.dir.path()).unwrap();
    let cell = |x| Msg::Rows { batch: with_x(&["b"], &[2], vec![Some(x)]), file: FileId(40) };
    live.send((GenId(6), Some(s), cell(200), None)).await.unwrap();
    live.send((GenId(6), Some(s), Msg::Mark(Mark::End), None)).await.unwrap();
    live.send((GenId(5), Some(t), cell(100), None)).await.unwrap();
    live.send((GenId(5), Some(t), Msg::Mark(Mark::End), None)).await.unwrap();
    let (mut seen, mut ends) = (vec![], 0);
    while ends < 2 {
        let ev = tokio::time::timeout(std::time::Duration::from_secs(5), events.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        match ev.msg {
            Msg::Rows { batch, .. } => {
                let x = batch["x"].as_primitive::<arrow_array::types::Int64Type>().iter();
                seen.extend(x.map(|x| (ev.table, x)));
            }
            Msg::Mark(Mark::End) => ends += 1,
            _ => {}
        }
    }
    let want = [(t, Some(1)), (t, Some(100)), (s, Some(1)), (s, Some(200))];
    assert_eq!(seen, want, "each side's read row takes the cell its own writer sends");
}

#[tokio::test]
async fn a_read_row_takes_a_cell_its_writer_found_in_a_cache_run() {
    let (_s, store, lease, drivers) = cell_feed().await;
    let mut w = crate::storage::CellWriter::new("y", Key([3; 16]));
    w.push(FileId(4), &[0], &[Key([4; 16])], &[], Arc::new(Int64Array::from(vec![42]))).unwrap();
    let run = w.round().unwrap().pop().unwrap();
    let f = crate::storage::write_cell_run(&store, TableId(1), FileId(40), &run, &[]).await.unwrap();
    let run = crate::engine::tests::cache(f.tail.clone(), run.op_key);
    let (live, input) = mpsc::channel(8);
    let (mut events, _) = feed(store, &lease, &drivers, (input, false, None), _s.dir.path()).unwrap();
    // The writer sends no row for 2: its cell was a hit, named by the notice.
    let hits = fg_model::wire::Hits { column: "x".into(), run: Box::new(run), rows: vec![(Pos(vec![2]), 0)] };
    live.send((GenId(5), Some(lease.table), Msg::Mark(Mark::Hits(hits)), None)).await.unwrap();
    live.send((GenId(5), Some(lease.table), Msg::Mark(Mark::End), None)).await.unwrap();
    let mut seen = vec![];
    loop {
        let ev = tokio::time::timeout(std::time::Duration::from_secs(5), events.recv()).await.unwrap();
        match ev.unwrap().unwrap().msg {
            Msg::Rows { batch, .. } => {
                seen.extend(batch["x"].as_primitive::<arrow_array::types::Int64Type>().iter());
            }
            Msg::Mark(Mark::End) => break,
            Msg::Mark(Mark::Hits(_)) => panic!("a notice of hits goes no further than the feed"),
            _ => {}
        }
    }
    assert_eq!(seen, [Some(1), Some(42)], "the hit's value, read from its run");
}

#[tokio::test]
async fn a_writer_voiding_read_rows_sends_them_again_after_its_void() {
    let (_s, store, lease, drivers) = cell_feed().await;
    let (live, input) = mpsc::channel(8);
    let (mut events, _) = feed(store, &lease, &drivers, (input, false, None), _s.dir.path()).unwrap();
    // Writer 5 re-copies its rows: it voids 1 and 2 (read committed), then sends them anew.
    let void = fg_model::ids::PosRange { lo: Pos(vec![1]), hi: Some(Pos(vec![3])) };
    live.send((GenId(5), Some(lease.table), Msg::Void(vec![void]), None)).await.unwrap();
    let again = with_x(&["a", "b"], &[1, 2], vec![Some(10), Some(20)]);
    let again = Msg::Rows { batch: again, file: FileId(17) };
    live.send((GenId(5), Some(lease.table), again, None)).await.unwrap();
    live.send((GenId(5), Some(lease.table), Msg::Mark(Mark::End), None)).await.unwrap();
    let mut seen = vec![];
    while let Some(ev) = events.recv().await {
        match ev.unwrap().msg {
            Msg::Rows { batch, .. } => {
                let x = batch["x"].as_primitive::<arrow_array::types::Int64Type>().iter();
                seen.extend(
                    pos_values(batch["_pos"].as_ref()).into_iter().zip(x).map(|(p, x)| format!("{p}={x:?}")),
                );
            }
            Msg::Void(_) => seen.push("void".into()),
            _ => {}
        }
    }
    assert_eq!(
        seen,
        ["void", "1=Some(10)", "2=Some(20)"],
        "the void, then the rows sent again; no voided row"
    );
}

#[tokio::test]
async fn a_followed_append_is_read_once_when_accepted_and_skipped_at_its_commit() {
    let (s, store, mut lease) = committed(&["t"]).await;
    let catalog = StoreCatalog::open(s.dir.path().join("c.sqlite").to_str().unwrap()).await.unwrap();
    let t = lease.inputs[0].table;
    let lance = async || catalog.last_commit_seq().await.unwrap();
    lease.lance = vec![(t, lance().await)];
    let names: std::collections::BTreeSet<String> = ["_id", "_pos", "x"].map(String::from).into();
    let c = with_x(&["c"], &[3], vec![Some(7)]);
    let f = crate::storage::write_fragment(&store, t, FileId(40), &c).await.unwrap();
    lease.state.files.push(fg_model::record::File {
        table_id: t,
        id: FileId(40),
        fragment: FileId(40),
        column_name: None,
        op_key: None,
        value_type: None,
        version: 2,
        rows: f.rows,
        tail_start: f.tail.start,
        tail_end: f.tail.end,
        size: f.size,
        retired: None,
        extra: serde_json::to_string(&f.extra).unwrap(),
        span: String::new(),
    });
    let watch =
        || merge::Watch::new(store.clone(), &lease, vec![(t, merge::Reads::Plain, Some(names.clone()))]);
    let (mut early, mut late) = (watch(), watch());
    let accepted = Notice { accepted: vec![(t, vec![(FileId(40), f.size)])], ..Notice::default() };
    let read = early.edits(&accepted).await.unwrap();
    let op = fg_model::edge::CommitOp::AppendSource {
        source_id: format!("t{}", t.0),
        seq: 40,
        group: crate::storage::ref_group_key(t, &f),
    };
    catalog.commit(&store, vec![op], 0).await.unwrap();
    let commit = Notice { lance: vec![(t, lance().await)], ..Notice::default() };
    let rows = |evs: Vec<Event>| {
        let rows = evs.into_iter().filter_map(|e| match e.msg {
            Msg::Rows { batch, file } => Some((file, batch)),
            _ => None,
        });
        rows.collect::<Vec<_>>()
    };
    let (skipped, at_commit) = (early.edits(&commit).await.unwrap(), late.edits(&commit).await.unwrap());
    let (read, skipped, at_commit) = (rows(read), rows(skipped), rows(at_commit));
    assert_eq!(read, at_commit, "read when accepted, as the commit would have read it");
    assert!(read.len() == 1 && skipped.is_empty(), "once: {skipped:?}");
}

impl Fragments {
    pub(crate) fn left(&self) -> usize {
        self.left.lock().unwrap().len()
    }
}
