use super::*;

fn spec(max_items: u32, max_cost: Option<f64>) -> BatchSpec {
    BatchSpec { max_items, max_cost, cost: None, max_wait_ms: 0 }
}

fn policy(retries: u32) -> Policy {
    let backoff = Backoff { first: Duration::from_millis(1), ..Backoff::default() };
    Policy { retries, timeout: None, backoff }
}

#[test]
fn packs_by_items_cost_and_wait() {
    assert_eq!(pack(3, None, None), [vec![0], vec![1], vec![2]], "no Batch: a row per call");
    assert_eq!(pack(5, None, Some(&spec(2, None))), [vec![0, 1], vec![2, 3], vec![4]]);
    // Cheapest first; a call closes before it would pass max_cost (4 fits); a costly row goes alone.
    let cost = [5.0, 1.0, 9.0, 2.0, 1.0];
    let packed = pack(5, Some(&cost), Some(&spec(10, Some(4.0))));
    assert_eq!(packed, [vec![1, 3, 4], vec![0], vec![2]]);
    let column = arrow_array::Int64Array::from(vec![Some(3), None]);
    assert_eq!(costs(&column).unwrap(), [3.0, 1.0], "a null costs 1");
}

fn oom() -> Fault {
    Fault::Oom("MemoryError".into())
}

#[tokio::test]
async fn oom_halves_and_keeps_siblings() {
    // Calls of more than two rows run out of memory; row 3 fails alone.
    let calls = Mutex::new(vec![]);
    let limit = Limit::new(4);
    let call = |rows: Vec<usize>| -> BoxFuture<'_, Result<usize, Fault>> {
        calls.lock().unwrap().push(rows.clone());
        Box::pin(async move {
            match rows.len() > 2 || rows.contains(&3) {
                true => Err(oom()),
                false => Ok(rows.len()),
            }
        })
    };
    let p = policy(3);
    let mut got = attempt(vec![(0..6).collect()], &p, &limit, &call).await;
    got.sort_by_key(|g| g.0.clone());
    let ok: Vec<Vec<usize>> = got.iter().filter(|g| g.1.is_ok()).map(|g| g.0.clone()).collect();
    assert_eq!(ok, [vec![0], vec![1, 2], vec![4, 5]], "siblings keep their values");
    let failed: Vec<_> =
        got.iter().filter_map(|g| g.1.as_ref().err().map(|e| (g.0.clone(), e.clone()))).collect();
    assert_eq!(failed, [(vec![3], Failure { fault: oom(), attempts: 1 })], "a row that cannot fit alone");
    // An all-failed batch splits too, down to single rows that use up their attempts.
    let always = |_: Vec<usize>| -> BoxFuture<'_, Result<usize, Fault>> {
        Box::pin(async { Err(Fault::Lost("x".into())) })
    };
    let got = attempt(vec![vec![0, 1]], &p, &limit, &always).await;
    let attempts: Vec<(Vec<usize>, u32)> =
        got.into_iter().map(|g| (g.0, g.1.unwrap_err().attempts)).collect();
    assert_eq!(attempts, [(vec![0], 3), (vec![1], 3)]);
}

#[tokio::test]
async fn concurrency_shrinks_on_oom_and_grows_on_success() {
    let limit = Limit::new(8);
    limit.oom();
    limit.oom();
    assert_eq!(limit.now(), 2, "each OOM halves the limit");
    let (a, b) = (limit.acquire().await, limit.acquire().await);
    let third = tokio::time::timeout(Duration::from_millis(50), limit.acquire()).await;
    assert!(third.is_err(), "no third call while the limit is 2");
    limit.success();
    assert_eq!(limit.now(), 3);
    let c =
        tokio::time::timeout(Duration::from_secs(5), limit.acquire()).await.expect("room after a success");
    drop((a, b, c));
    (0..10).for_each(|_| limit.success());
    assert_eq!(limit.now(), 8, "never above the op's maximum");
    (0..4).for_each(|_| limit.oom());
    assert_eq!(limit.now(), 1, "never below one");
}

#[tokio::test]
async fn a_timed_out_call_gives_up_its_worker() {
    let (node, _stuck) = fg_link::pair(fg_link::Carrier::Mem(Default::default())).await.unwrap();
    let k = fg_model::ids::Key::default();
    let (slots, op) = (Slots::over(vec![node]), fg_logic::ir::OpSpec::new("f", k, "python", "f"));
    let call = || crate::stamp::call(&op, k, RecordBatch::new_empty(Arc::new(arrow_schema::Schema::empty())));
    let timed = exchange(&slots, call(), Some(Duration::from_millis(20))).await;
    assert!(matches!(timed, Err(Fault::User { .. })), "a timeout");
    assert!(slots.call(call()).await.is_err(), "the timed-out call's stuck worker takes no next call");
}
