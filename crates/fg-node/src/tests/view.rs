use super::*;
use crate::stored::ViewDriver;
use crate::zset::{session, weights};
use arrow_array::{ArrayRef, Int8Array, Int64Array, StringArray};
use fg_model::ids::TableId;
use fg_store::objstore::Store;
use fg_testkit::TempStore;
use futures::{TryStreamExt, future::BoxFuture, stream::BoxStream};
use lance::deps::datafusion::arrow::util::display::array_value_to_string;
use std::sync::{Arc, Mutex};

type Row<'a> = (&'a str, &'a str, i64, i8, &'a [i64]);
type Inputs = Vec<(String, SchemaRef)>;

/// Edge rows `_id, g, x, _pos, __fg_weight`; `g` is named `group`.
fn edge<'a>(group: &str, rows: &[Row<'a>]) -> RecordBatch {
    let s =
        |f: fn(&Row<'a>) -> &'a str| Arc::new(StringArray::from_iter_values(rows.iter().map(f))) as ArrayRef;
    let x: ArrayRef = Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.2)));
    let pos: ArrayRef = Arc::new(Pos::to_arrow(&rows.iter().map(|r| Pos(r.4.to_vec())).collect::<Vec<_>>()));
    let w: ArrayRef = Arc::new(Int8Array::from_iter_values(rows.iter().map(|r| r.3)));
    let columns = [("_id", s(|r| r.0)), (group, s(|r| r.1)), ("x", x), ("_pos", pos), ("__fg_weight", w)];
    RecordBatch::try_from_iter(columns).unwrap()
}

/// Each row as `values:weight@pos`.
fn show(b: Option<RecordBatch>) -> Vec<String> {
    let Some(b) = b else { return vec![] };
    let (s, pos, w) = (b.schema(), crate::zset::positions(&b).unwrap(), weights(&b).unwrap());
    let keep = |n: &str| n != "_pos" && n != "_rowaddr" && !n.starts_with("__fg_");
    let cols: Vec<_> = (0..b.num_columns()).filter(|&c| keep(s.field(c).name())).collect();
    let v = |i| {
        cols.iter().map(|&c| array_value_to_string(b.column(c), i).unwrap()).collect::<Vec<_>>().join(",")
    };
    (0..b.num_rows()).map(|i| format!("{}:{}@{:?}", v(i), w[i], pos[i].0)).collect()
}

/// A view over `inputs` (table, name of its `g` column) and the fixed table `f`, spilling past
/// `budget` bytes.
async fn view_in(sql: &str, inputs: &[(&str, &str)], budget: usize) -> (View, TempStore) {
    view_of(sql, inputs.iter().map(|(t, g)| (t.to_string(), edge(g, &[]).schema())).collect(), budget, None)
        .await
}

/// With `s`, a fixed table `s` too.
async fn view_of(sql: &str, inputs: Inputs, n: usize, s: Option<RecordBatch>) -> (View, TempStore) {
    let ctx = session();
    let f = arrow_array::record_batch!(("k", Utf8, ["g", "h"]), ("name", Utf8, ["G", "H"])).unwrap();
    ctx.register_batch("f", f).unwrap();
    if let Some(s) = s {
        ctx.register_batch("s", s).unwrap();
    }
    let s = TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    (View::new(ctx, sql, inputs, 7, &Spill { store, dir: "spill".into(), budget: n }).await.unwrap(), s)
}

async fn view(sql: &str, inputs: &[(&str, &str)]) -> (View, TempStore) {
    view_in(sql, inputs, 1).await
}

#[tokio::test]
async fn zset_weights_through_linear_ops_and_aggregates() {
    let aggs = "SELECT g, count(*) AS n, sum(x) AS s, avg(x) AS a, var(x) AS v FROM t GROUP BY g";
    let (a1, b3, b5) = (("a", "g", 1, 1, &[0][..]), ("b", "g", 3, 1, &[1][..]), ("b", "g", 5, 1, &[1][..]));
    fg_testkit::cases!(for (sql, chunks, want) in {
        "filter" => ("SELECT _id, x FROM t WHERE x > 1", vec![vec![a1, b3, ("b", "g", 3, -1, &[1])]], vec![vec!["b,3:1@[1]", "b,3:-1@[1]"]]),
        "project" => ("SELECT _id, x * 10 AS y FROM t", vec![vec![("a", "g", 1, -1, &[0])]], vec![vec!["a,10:-1@[0]"]]),
        "union all arms" => ("SELECT _id, x FROM t UNION ALL SELECT _id, x + 1 AS x FROM t", vec![vec![a1, b3]], vec![vec!["a,1:1@[0, 0]", "a,2:1@[0, 1]", "b,3:1@[1, 0]", "b,4:1@[1, 1]"]]),
        "spilled fixed join" => ("SELECT t._id, f.name FROM t JOIN f ON f.k = t.g", vec![vec![a1, ("b", "h", 2, -1, &[1]), ("c", "z", 3, 1, &[2])]], vec![vec!["a,G:1@[0]", "b,H:-1@[1]"]]),
        "aggregates: insert, update, delete" => (aggs, vec![vec![a1, b3], vec![(b3.0, "g", 3, -1, b3.4), b5], vec![(a1.0, "g", 1, -1, a1.4), (b5.0, "g", 5, -1, b5.4)]],
            vec![vec!["g,2,4,2.0,2.0:1@[7, 0]"], vec!["g,2,4,2.0,2.0:-1@[7, 0]", "g,2,6,3.0,8.0:1@[7, 0]"], vec!["g,2,6,3.0,8.0:-1@[7, 0]"]]),
    } {
        let (mut v, _s) = view(sql, &[("t", "g")]).await;
        assert_eq!(v.runs() > 0, sql.contains("JOIN"));
        for (chunk, want) in chunks.iter().zip(want) {
            assert_eq!(show(v.rows(0, &edge("g", chunk)).await.unwrap()), want);
        }
    });
    // Arms over two live inputs: each chunk runs alone, never against the other's rows so far.
    let (mut v, _s) =
        view("SELECT _id, x FROM t UNION ALL SELECT _id, x FROM u", &[("t", "g"), ("u", "g")]).await;
    assert_eq!(show(v.rows(0, &edge("g", &[a1])).await.unwrap()), ["a,1:1@[0, 0]"]);
    assert_eq!(show(v.rows(1, &edge("g", &[b3])).await.unwrap()), ["b,3:1@[1, 1]"]);
    // A computed column with no cell yet arrives all-null: it reads as its declared type.
    let mut fields = edge("g", &[]).schema().fields().to_vec();
    fields[2] = Arc::new(fields[2].as_ref().clone().with_nullable(true));
    let (mut v, _s) = view_of(aggs, vec![("t".into(), Arc::new(Schema::new(fields)))], 1, None).await;
    let mut columns = edge("g", &[a1]).columns().to_vec();
    columns[2] = arrow_array::new_null_array(&arrow_schema::DataType::Null, 1);
    let names = ["_id", "g", "x", "_pos", "__fg_weight"];
    let untyped = RecordBatch::try_from_iter(names.into_iter().zip(columns)).unwrap();
    assert_eq!(show(v.rows(0, &untyped).await.unwrap()), ["g,1,,,:1@[7, 0]"]);
}

/// The input's current rows, and how often they were scanned.
type Rows = Arc<Mutex<(Vec<RecordBatch>, usize)>>;

impl Source for Rows {
    fn scan(&self) -> BoxFuture<'_, Result<BoxStream<'static, Result<RecordBatch>>>> {
        let mut s = self.lock().unwrap();
        s.1 += 1;
        let rows = s.0.clone();
        Box::pin(async move { Ok(futures::stream::iter(rows.into_iter().map(Ok)).boxed()) })
    }
}

#[tokio::test]
async fn min_max_recompute_only_when_the_extreme_goes() {
    let (mut v, _s) = view("SELECT g, min(x) AS lo, max(x) AS hi FROM t GROUP BY g", &[("t", "g")]).await;
    let rows = Rows::default();
    v.source(Box::new(rows.clone()));
    let (a, b, c) = (("a", "g", 1, 1, &[0][..]), ("b", "g", 5, 1, &[1][..]), ("c", "g", 3, 1, &[2][..]));
    assert_eq!(show(v.rows(0, &edge("g", &[a, b, c])).await.unwrap()), ["g,1,5:1@[7, 0]"]);
    assert!(v.rows(0, &edge("g", &[(c.0, "g", 3, -1, c.4)])).await.unwrap().is_none());
    // No scan so far; the input now holds a alone.
    assert_eq!(std::mem::replace(&mut *rows.lock().unwrap(), (vec![edge("g", &[a])], 0)).1, 0);
    let got = show(v.rows(0, &edge("g", &[(b.0, "g", 5, -1, b.4)])).await.unwrap());
    assert_eq!(got, ["g,1,5:-1@[7, 0]", "g,1,1:1@[7, 0]"]);
    assert_eq!(rows.lock().unwrap().1, 1);
}

#[tokio::test]
async fn parent_index_evicts_on_advanced() {
    let sql = "SELECT c._id, p.x FROM c JOIN p ON c._parent = p._id";
    let (mut v, _s) = view_in(sql, &[("c", "_parent"), ("p", "g")], BUDGET).await;
    let parents = edge("g", &[("p0", "", 1, 1, &[0]), ("p1", "", 2, 1, &[1])]);
    assert!(v.rows(1, &parents).await.unwrap().is_none());
    let children = edge("_parent", &[("c0", "p0", 0, 1, &[0, 0])]);
    assert_eq!(show(v.rows(0, &children).await.unwrap()), ["c0,1:1@[0, 0]"]);
    assert_eq!((v.held(0), v.held(1)), (1, 2));
    // Every child below [1] has arrived, so p0 can match nothing more; p1 can.
    v.advanced(0, &Pos(vec![1])).await.unwrap();
    assert_eq!(v.held(1), 1);
    v.advanced(1, &Pos(vec![1])).await.unwrap();
    assert_eq!(v.held(0), 0);
    // Spilled: p0's run leaves whole, p1 is filtered out of the run it shares with p2.
    let (mut v, _s) = view(sql, &[("c", "_parent"), ("p", "g")]).await;
    let p2 = ("p2", "", 3, 1, &[2][..]);
    for ps in [vec![("p0", "", 1, 1, &[0][..])], vec![("p1", "", 2, 1, &[1]), p2]] {
        v.rows(1, &edge("g", &ps)).await.unwrap();
    }
    let runs = v.runs();
    v.advanced(0, &Pos(vec![2])).await.unwrap();
    assert_eq!(v.runs(), runs - 1);
    let late = [("c9", "p0", 0, 1, &[0, 9][..]), ("c8", "p1", 0, 1, &[1, 8]), ("c2", "p2", 0, 1, &[2, 0])];
    assert_eq!(show(v.rows(0, &edge("_parent", &late)).await.unwrap()), ["c2,3:1@[2, 0]"]);
}

#[tokio::test]
async fn live_join_is_symmetric_and_spills() {
    let sql = "SELECT t._id, u._id AS o FROM t JOIN u ON t.g = u.g";
    let (b, c, d) = (("b", "g", 0, 1, &[1][..]), ("c", "g", 0, 1, &[0][..]), ("d", "h", 0, 1, &[1][..]));
    let deltas =
        [(0, vec![("a", "g", 0, 1, &[0][..]), b]), (1, vec![c, d]), (0, vec![("b", "g", 0, -1, &[1])])];
    let want = [vec![], vec!["a,c:1@[0]", "b,c:1@[1]"], vec!["b,c:-1@[1]"]];
    for budget in [1, BUDGET] {
        let (mut v, _s) = view_in(sql, &[("t", "g"), ("u", "g")], budget).await;
        for ((k, rows), want) in deltas.iter().zip(&want) {
            let mut got = show(v.rows(*k, &edge("g", rows)).await.unwrap());
            got.sort();
            assert_eq!(got, *want);
        }
        // Spilled runs merge: 20 more `h` rows on u, then one on t meets all 21.
        let ids: Vec<String> = (0..20).map(|i| format!("u{i}")).collect();
        for (i, id) in ids.iter().enumerate() {
            v.rows(1, &edge("g", &[(id, "h", 0, 1, &[i as i64 + 2])])).await.unwrap();
        }
        let got = v.rows(0, &edge("g", &[("e", "h", 0, 1, &[9])])).await.unwrap();
        assert_eq!(got.map(|b| b.num_rows()), Some(21));
        assert_eq!((1..16).contains(&v.runs()), budget == 1, "{} runs", v.runs());
    }
    // An aggregate over the join takes the deltas of both sides.
    let sql = "SELECT t.g, count(*) AS n FROM t JOIN u ON t.g = u.g GROUP BY t.g";
    let (mut v, _s) = view(sql, &[("t", "g"), ("u", "g")]).await;
    assert!(v.rows(0, &edge("g", &deltas[0].1)).await.unwrap().is_none());
    assert_eq!(show(v.rows(1, &edge("g", &[c])).await.unwrap()), ["g,2:1@[7, 0]"]);
    let got = show(v.rows(1, &edge("g", &[("e", "g", 0, 1, &[3])])).await.unwrap());
    assert_eq!(got, ["g,2:-1@[7, 0]", "g,4:1@[7, 0]"]);
}

/// A delta of one side finds the other's rows in its own order; they come out in `_pos` order, as a
/// stored fragment keeps its rows.
#[tokio::test]
async fn a_live_join_delta_comes_out_in_pos_order() {
    let (mut v, _s) =
        view("SELECT t._id, u._id AS o FROM t JOIN u ON t.g = u.g", &[("t", "g"), ("u", "g")]).await;
    v.rows(0, &edge("g", &[("a", "g", 0, 1, &[0]), ("b", "h", 0, 1, &[1])])).await.unwrap();
    let got = show(v.rows(1, &edge("g", &[("c", "h", 0, 1, &[0]), ("d", "g", 0, 1, &[1])])).await.unwrap());
    assert_eq!(got, ["a,d:1@[0]", "b,c:1@[1]"]);
}

/// A LEFT join of two live inputs: a first match retracts the NULL-padded row, the last match's
/// delete brings it back.
#[tokio::test]
async fn live_left_join_swaps_padded_rows() {
    let sql = "SELECT t._id, u._id AS o FROM t LEFT JOIN u ON t.g = u.g";
    let (mut v, _s) = view(sql, &[("t", "g"), ("u", "g")]).await;
    let got = show(v.rows(0, &edge("g", &[("a", "g", 0, 1, &[0]), ("b", "h", 0, 1, &[1])])).await.unwrap());
    assert_eq!(got, ["a,:1@[0]", "b,:1@[1]"]);
    let mut got = show(v.rows(1, &edge("g", &[("c", "g", 0, 1, &[0])])).await.unwrap());
    got.sort();
    assert_eq!(got, ["a,:-1@[0]", "a,c:1@[0]"]);
    assert!(
        v.rows(1, &edge("g", &[("d", "g", 0, 1, &[1])])).await.unwrap().is_some_and(|b| b.num_rows() == 1)
    );
    assert!(v.rows(1, &edge("g", &[("e", "x", 0, 1, &[2])])).await.unwrap().is_none(), "no kept row at x");
    let mut got =
        show(v.rows(1, &edge("g", &[("c", "g", 0, -1, &[0]), ("d", "g", 0, -1, &[1])])).await.unwrap());
    got.sort();
    assert_eq!(got, ["a,:1@[0]", "a,c:-1@[0]", "a,d:-1@[0]"]);
}

/// A LEFT join beside an inner one: a change to the side it does not keep reaches the rows it
/// touches through both joins, and swaps their padded rows.
#[tokio::test]
async fn left_join_beside_another_swaps_padded_rows() {
    let sql = "SELECT t._id, u._id AS o, w._id AS q FROM t LEFT JOIN u ON t.g = u.g JOIN w ON w.g = t.g";
    let (mut v, _s) = view(sql, &[("t", "g"), ("u", "g"), ("w", "g")]).await;
    assert!(v.rows(0, &edge("g", &[("a", "g", 0, 1, &[0])])).await.unwrap().is_none());
    assert_eq!(show(v.rows(2, &edge("g", &[("wa", "g", 0, 1, &[5])])).await.unwrap()), ["a,,wa:1@[0]"]);
    let mut got = show(v.rows(1, &edge("g", &[("c", "g", 0, 1, &[3])])).await.unwrap());
    got.sort();
    assert_eq!(got, ["a,,wa:-1@[0]", "a,c,wa:1@[0]"]);
    let mut got = show(v.rows(1, &edge("g", &[("c", "g", 0, -1, &[3])])).await.unwrap());
    got.sort();
    assert_eq!(got, ["a,,wa:1@[0]", "a,c,wa:-1@[0]"]);
}

#[tokio::test]
async fn fixed_edit_rejoins_only_its_keys() {
    let (mut v, _s) = view("SELECT t._id, f.name FROM t JOIN f ON f.k = t.g", &[("t", "g")]).await;
    let rows = [("a", "g", 0, 1, &[0][..]), ("b", "h", 0, 1, &[1][..])];
    assert_eq!(show(v.rows(0, &edge("g", &rows)).await.unwrap()), ["a,G:1@[0]", "b,H:1@[1]"]);
    let edit = arrow_array::record_batch!(
        ("k", Utf8, ["g", "g"]),
        ("name", Utf8, ["G", "G2"]),
        ("__fg_weight", Int8, [-1, 1])
    );
    let edit = edit.unwrap();
    let f = v.input("f").unwrap();
    assert_eq!(show(v.rows(f, &edit).await.unwrap()), ["a,G:-1@[0]", "a,G2:1@[0]"]);
}

/// A chain of 50 views (fixed-side joins and sums) streams each commit of 200 rows through at a
/// cost that does not grow with the commits before it, though the joins hold every row seen.
#[tokio::test]
async fn view_chain_cost_stays_flat() {
    let (mut chain, mut took): (Vec<(View, TempStore)>, _) = (vec![], vec![]);
    let ids: Vec<String> = (0..200).map(|i| i.to_string()).collect();
    for n in 0..40i64 {
        let start = std::time::Instant::now();
        let pos = [n];
        let mut rows =
            edge("g", &ids.iter().map(|id| (id.as_str(), "g", n, 1, &pos[..])).collect::<Vec<_>>());
        for i in 0..50 {
            if chain.len() == i {
                let sql = [
                    "SELECT t.g, t.x + 1 AS x FROM t JOIN f ON f.k = t.g",
                    "SELECT g, sum(x) AS x FROM t GROUP BY g",
                ];
                chain.push(view_of(sql[i % 2], vec![("t".into(), rows.schema())], BUDGET, None).await);
            }
            let n_in = rows.num_rows();
            rows = chain[i].0.rows(0, &rows).await.unwrap().unwrap();
            assert!(chain[i].0.bound() <= n_in + 1, "a join hop ran over more than the delta and its match");
        }
        took.push(start.elapsed());
        assert_eq!(rows.num_rows(), if n == 0 { 1 } else { 2 });
    }
    assert_eq!(chain[0].0.held(0), 200 * 40, "the first join holds every row");
    let (first, last) = (took[1..10].iter().min().unwrap(), took[30..].iter().min().unwrap());
    assert!(last < &(*first * 3), "{first:?} then {last:?}");
}

#[tokio::test]
async fn stored_edits_rejoin_only_the_rows_they_touch() {
    use crate::feed::merge::{Stored, Version, edits};
    use fg_store::tables::{Change, commit, write_fragment};
    let s = TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let catalog =
        fg_store::catalog::Catalog::open(s.dir.path().join("c.sqlite").to_str().unwrap()).await.unwrap();
    let t = catalog.create_table("f").await.unwrap();
    let mut versions = vec![];
    for (f, rows, deletes) in
        [(16, [("a", "A", 0), ("b", "B", 1)], vec![]), (17, [("b", "B2", 1), ("c", "C", 2)], vec![1])]
    {
        let b = edge("name", &rows.map(|(id, n, p)| (id, n, 0, 1, &[[0], [1], [2]][p as usize][..])));
        let file = write_fragment(&store, t, fg_model::ids::FileId(f), &b.project(&[0, 1, 3]).unwrap())
            .await
            .unwrap();
        let deletes =
            deletes.into_iter().map(|o| fg_model::ids::RowAddr::new(fg_model::ids::FileId(16), o)).collect();
        commit(&store, &catalog, &[Change { table: t, files: vec![file], deletes, job: None }])
            .await
            .unwrap();
        let lance = catalog.head(t).await.unwrap().unwrap();
        let files = catalog.files(t, lance).await.unwrap();
        versions.push(Version { table: t, lance, files, recipes: vec![] });
    }
    let delta = edits(&store, &versions[0], &versions[1], &[], &["name", "_id", "_pos"]).await.unwrap();
    assert_eq!(show(delta.clone()), ["B,b:-1@[1]", "B2,b:1@[1]", "C,c:1@[2]"]);
    let columns = vec!["_id".into(), "name".into()];
    let stored = Stored { store, version: versions[0].clone(), columns, tail: None };
    let rows: Vec<RecordBatch> = stored.scan().await.unwrap().try_collect().await.unwrap();
    let rows = lance::deps::datafusion::arrow::compute::concat_batches(&rows[0].schema(), &rows).unwrap();
    assert_eq!(rows.num_rows(), 2);
    // The stored rows as a fixed side: its edits rejoin only the live rows they touch.
    let sql = "SELECT t._id, s.name FROM t JOIN s ON s._id = t.g";
    let (mut v, _t) = view_of(sql, vec![("t".into(), edge("g", &[]).schema())], 1, Some(rows)).await;
    let live = edge("g", &[("x", "b", 0, 1, &[5]), ("y", "a", 0, 1, &[6])]);
    assert_eq!(show(v.rows(0, &live).await.unwrap()), ["x,B:1@[5]", "y,A:1@[6]"]);
    let k = v.input("s").unwrap();
    assert_eq!(show(v.rows(k, &delta.unwrap()).await.unwrap()), ["x,B:-1@[5]", "x,B2:1@[5]"]);
}

#[tokio::test]
async fn view_driver_stores_rows_and_voids_them_by_id() {
    use crate::engine::{Event, Sink};
    use fg_model::ids::FileId;
    let (node, coordinator) = fg_link::pair(fg_link::Carrier::Mem(Default::default())).await.unwrap();
    let outbox = crate::upload::Outbox::new(crate::upload::Window::new(1 << 20), 1..99);
    let publish = node.open("publish").await.unwrap();
    let p = crate::publish::Publisher::new(fg_model::ids::GenId(1), TableId(2), publish, outbox);
    let (v, s) = view("SELECT _id, x FROM t WHERE x > 1", &[("t", "g")]).await;
    let ((out, mut down), store) =
        (tokio::sync::mpsc::channel(8), || Store::new(Arc::new(s.faults.clone()), &s.url));
    let mut sink = Sink::new(store().unwrap(), p, out, std::time::Duration::from_secs(3600));
    let spill = Spill { store: store().unwrap(), dir: "w".into(), budget: 1 };
    let mut d = ViewDriver::new(v, vec![TableId(1)], &spill, None);
    let mut send = async |rows: &[Row<'_>]| {
        let msg = Msg::Rows { batch: edge("g", rows), file: FileId(16) };
        d.on(Event { table: TableId(1), msg }, &mut sink).await?;
        let ms: Vec<Msg> = std::iter::from_fn(|| down.try_recv().ok()).collect();
        let Some(Msg::Rows { file: f, .. }) = ms.first() else { panic!("no rows") };
        Ok::<_, fg_model::Error>((ms.iter().flat_map(|m| show(m.batch().cloned())).collect::<Vec<_>>(), *f))
    };
    let (got, written) =
        send(&[("a", "g", 1, 1, &[0]), ("b", "g", 2, 1, &[1]), ("c", "g", 3, 1, &[2])]).await.unwrap();
    assert_eq!(got, ["b,2:1@[1]", "c,3:1@[2]"]);
    // An update of b: −1 old, then +1 new; a's −1 is filtered out before it reaches the store. c's −1
    // lacks the value its filter reads (a cell this job computed): its position drops c for its +1.
    let b: [Row; 3] = [("b", "g", 2, -1, &[1]), ("b", "g", 5, 1, &[1]), ("a", "g", 1, -1, &[0])];
    let c: [Row; 2] = [("c", "g", 0, -1, &[2]), ("c", "g", 7, 1, &[2])];
    assert_eq!(send(&[&b[..], &c].concat()).await.unwrap().0, ["b,2:-1@[1]", "b,5:1@[1]", "c,7:1@[2]"]);
    // An update's +1 may come before its −1 (the edge races the watch): that −1 voids the old row.
    assert_eq!(send(&[("c", "g", 8, 1, &[2])]).await.unwrap().0, ["c,8:1@[2]"]);
    assert_eq!(send(&[("c", "g", 7, -1, &[2])]).await.unwrap().0, ["c,7:-1@[2]"]);
    assert!(send(&[("c", "g", 9, 1, &[5])]).await.is_err(), "another row with c's _id");
    assert!(send(&[("z", "g", 9, -1, &[9])]).await.is_err(), "a −1 of a row never written");
    sink.publish(fg_model::wire::Round::Now).await.unwrap();
    let link = coordinator.accept().await.unwrap();
    let part = loop {
        if let Some(Msg::Part(p)) = link.recv().await.unwrap() {
            break *p;
        }
    };
    let voids = vec![(written, vec![0]), (written, vec![1]), (FileId(written.0 + 1), vec![1])];
    assert_eq!((part.files.len(), part.voids), (3, voids));
}

/// A merge's output runs end at a bounded key map: 8 runs of 600 keys merge into 4096 + 704.
#[tokio::test]
async fn merged_runs_bound_their_key_maps() {
    let s = TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    let mut keyed = crate::spill::Keyed::new(&Spill { store, dir: "k".into(), budget: 1 }, "t");
    for r in 0..8 {
        let ids: Vec<String> = (0..600).map(|i| format!("{r}.{i}")).collect();
        let rows = edge("g", &ids.iter().map(|id| (id.as_str(), "g", 0, 1, &[0][..])).collect::<Vec<_>>());
        keyed.insert(&crate::spill::keys_of(rows.column(0)).unwrap(), &rows).await.unwrap();
    }
    assert_eq!(keyed.runs(), 2);
    let probe = crate::spill::keys_of(&StringArray::from(vec!["7.599", "0.0"])).unwrap();
    assert_eq!(keyed.probe(&probe).await.unwrap().map(|b| b.num_rows()), Some(2));
}

/// A view with no live input runs whole over its fixed sides, not the empty stand-ins it planned on.
#[tokio::test]
async fn a_view_of_fixed_sides_alone_runs_whole() {
    let sql = "SELECT k AS _id, name FROM f";
    let (v, _s) = view_of(sql, vec![], 1, None).await;
    let rows: Vec<RecordBatch> =
        crate::finite::whole(&v.ctx, sql, 7).await.unwrap().try_collect().await.unwrap();
    let shown: Vec<String> = rows.into_iter().flat_map(|b| show(Some(b))).collect();
    assert_eq!(shown, ["g,G:1@[7, 0]", "h,H:1@[7, 1]"]);
}

#[tokio::test]
async fn a_later_record_type_brings_its_columns_and_lacks_the_others() {
    let (mut v, _s) = view("SELECT * FROM t WHERE g = 'w'", &[("t", "g")]).await;
    assert_eq!(show(v.rows(0, &edge("g", &[("a", "m", 1, 1, &[0])])).await.unwrap()), Vec::<String>::new());
    let mut later = edge("g", &[("b", "w", 0, 1, &[1])]);
    later.remove_column(2); // no `x`, a `w` instead
    let w: ArrayRef = Arc::new(Int64Array::from(vec![6]));
    let later = crate::stamp::with_column(&later, "w", Default::default(), w).unwrap();
    assert_eq!(show(v.rows(0, &later).await.unwrap()), vec!["b,w,,6:1@[1]"]);
}
