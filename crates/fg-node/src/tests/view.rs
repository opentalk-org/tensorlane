use super::*;
use crate::zset::session;
use arrow_array::{ArrayRef, Int8Array, Int64Array, StringArray};
use fg_testkit::TempStore;
use futures::{future::BoxFuture, stream::BoxStream};
use lance::deps::datafusion::arrow::util::display::array_value_to_string;
use std::sync::{Arc, Mutex};

type Row<'a> = (&'a str, &'a str, i64, i8, &'a [i64]);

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
    let (n, pos, w) = (b.num_columns() - 2, crate::zset::positions(&b).unwrap(), weights(&b).unwrap());
    let value =
        |i| (0..n).map(|c| array_value_to_string(b.column(c), i).unwrap()).collect::<Vec<_>>().join(",");
    (0..b.num_rows()).map(|i| format!("{}:{}@{:?}", value(i), w[i], pos[i].0)).collect()
}

/// A view over `inputs` (table, name of its `g` column) and the fixed table `f`, spilling it.
async fn view(sql: &str, inputs: &[(&str, &str)]) -> (View, TempStore) {
    let ctx = session();
    let f = arrow_array::record_batch!(("k", Utf8, ["g", "h"]), ("name", Utf8, ["G", "H"])).unwrap();
    ctx.register_batch("f", f).unwrap();
    let inputs = inputs.iter().map(|(t, g)| (t.to_string(), edge(g, &[]).schema())).collect();
    let s = TempStore::default();
    let store = Store::new(Arc::new(s.faults.clone()), &s.url).unwrap();
    (View::new(ctx, sql, inputs, 7, &Spill { store, dir: "spill".into(), budget: 1 }).await.unwrap(), s)
}

#[tokio::test]
async fn zset_weights_through_linear_ops_and_aggregates() {
    let aggs = "SELECT g, count(*) AS n, sum(x) AS s, avg(x) AS a, var(x) AS v FROM t GROUP BY g";
    let (a1, b3, b5) = (("a", "g", 1, 1, &[0][..]), ("b", "g", 3, 1, &[1][..]), ("b", "g", 5, 1, &[1][..]));
    fg_testkit::cases!(for (sql, chunks, want) in {
        "filter" => ("SELECT _id, x FROM t WHERE x > 1", vec![vec![a1, b3, ("b", "g", 3, -1, &[1])]], vec![vec!["b,3:1@[1]", "b,3:-1@[1]"]]),
        "project" => ("SELECT _id, x * 10 AS y FROM t", vec![vec![("a", "g", 1, -1, &[0])]], vec![vec!["a,10:-1@[0]"]]),
        "union all arms" => ("SELECT _id, x FROM t UNION ALL SELECT _id, x + 1 AS x FROM t", vec![vec![a1]], vec![vec!["a,1:1@[0, 0]", "a,2:1@[0, 1]"]]),
        "spilled fixed join" => ("SELECT t._id, f.name FROM t JOIN f ON f.k = t.g", vec![vec![a1, ("b", "h", 2, -1, &[1]), ("c", "z", 3, 1, &[2])]], vec![vec!["a,G:1@[0]", "b,H:-1@[1]"]]),
        "aggregates: insert, update, delete" => (aggs, vec![vec![a1, b3], vec![(b3.0, "g", 3, -1, b3.4), b5], vec![(a1.0, "g", 1, -1, a1.4), (b5.0, "g", 5, -1, b5.4)]],
            vec![vec!["g,2,4,2.0,2.0:1@[7, 0]"], vec!["g,2,4,2.0,2.0:-1@[7, 0]", "g,2,6,3.0,8.0:1@[7, 0]"], vec!["g,2,6,3.0,8.0:-1@[7, 0]"]]),
    } {
        let (mut v, _s) = view(sql, &[("t", "g")]).await;
        assert_eq!(v.spilled(), sql.contains("JOIN"));
        for (chunk, want) in chunks.iter().zip(want) {
            assert_eq!(show(v.rows(0, &edge("g", chunk)).await.unwrap()), want);
        }
    });
    // Arms over two live inputs: each chunk runs alone, never against the other's rows so far.
    let (mut v, _s) =
        view("SELECT _id, x FROM t UNION ALL SELECT _id, x FROM u", &[("t", "g"), ("u", "g")]).await;
    assert_eq!(show(v.rows(0, &edge("g", &[a1])).await.unwrap()), ["a,1:1@[0, 0]"]);
    assert_eq!(show(v.rows(1, &edge("g", &[b3])).await.unwrap()), ["b,3:1@[1, 1]"]);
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
    let (mut v, _s) = view(sql, &[("c", "_parent"), ("p", "g")]).await;
    let parents = edge("g", &[("p0", "", 1, 1, &[0]), ("p1", "", 2, 1, &[1])]);
    assert!(v.rows(1, &parents).await.unwrap().is_none());
    let children = edge("_parent", &[("c0", "p0", 0, 1, &[0, 0])]);
    assert_eq!(show(v.rows(0, &children).await.unwrap()), ["c0,1:1@[0, 0]"]);
    assert_eq!((v.held(0), v.held(1)), (1, 2));
    // Every child below [1] has arrived, so p0 can match nothing more; p1 can.
    v.advanced(0, &Pos(vec![1])).unwrap();
    assert_eq!(v.held(1), 1);
    v.advanced(1, &Pos(vec![1])).unwrap();
    assert_eq!(v.held(0), 0);
}

#[test]
fn arm_void_resolves_to_addresses() {
    let rows: Vec<_> =
        [[0, 0], [0, 1], [1, 0], [1, 1], [2, 1]].map(|p| Pos(p.to_vec())).into_iter().zip(10..).collect();
    let void = [PosRange { lo: Pos(vec![1]), hi: Some(Pos(vec![2])) }];
    assert_eq!(resolve(&void, Some(1), &rows), [13]);
    assert_eq!(resolve(&void, None, &rows), [12, 13]);
}
