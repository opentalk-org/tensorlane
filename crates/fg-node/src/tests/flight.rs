use super::*;
use crate::batcher::{Limit, Oom, timed_out};
use fg_model::config::Backoff;
use std::sync::{Arc, Mutex};

/// `Tries` hearing nothing early, without handoff.
fn tries<'a, T>(policy: &'a Policy, limit: &'a Limit, call: &'a Attempt<'a, T>) -> Tries<'a, T> {
    Tries { policy, limit, call, done: &ignore::<T>, handoff: false }
}

fn ignore<T>(_: &[usize], _: &Result<T, Failure>, _: &[usize]) {}

fn policy(retries: u32) -> Policy {
    let backoff = Backoff { first: Duration::from_millis(1), ..Backoff::default() };
    Policy { retries, timeout: None, backoff }
}

fn oom() -> Fault {
    Fault::Oom(Oom::Raised, "MemoryError".into())
}

#[tokio::test]
async fn oom_halves_and_keeps_siblings() {
    // Calls of more than two rows run out of memory; row 3 fails alone.
    let calls = Mutex::new(vec![]);
    let limit = Limit::new(4);
    let call = |rows: Vec<usize>, _: Option<Arc<Running>>| -> BoxFuture<'_, Answer<usize>> {
        calls.lock().unwrap().push(rows.clone());
        Box::pin(async move {
            match rows.len() > 2 || rows.contains(&3) {
                true => Err(oom()),
                false => Ok((rows.len(), vec![])),
            }
        })
    };
    let p = policy(3);
    let mut got = attempt(vec![(0..6).collect()], &tries(&p, &limit, &call)).await;
    got.sort_by_key(|g| g.0.clone());
    let ok: Vec<Vec<usize>> = got.iter().filter(|g| g.1.is_ok()).map(|g| g.0.clone()).collect();
    assert_eq!(ok, [vec![0], vec![1, 2], vec![4, 5]], "siblings keep their values");
    let failed: Vec<_> =
        got.iter().filter_map(|g| g.1.as_ref().err().map(|e| (g.0.clone(), e.clone()))).collect();
    assert_eq!(failed, [(vec![3], Failure { fault: oom(), attempts: 1 })], "a row that cannot fit alone");
    // An all-failed batch splits too, down to single rows that use up their attempts.
    let always = |_: Vec<usize>, _: Option<Arc<Running>>| -> BoxFuture<'_, Answer<usize>> {
        Box::pin(async { Err(Fault::Lost("x".into())) })
    };
    let got = attempt(vec![vec![0, 1]], &tries(&p, &limit, &always)).await;
    let attempts: Vec<(Vec<usize>, u32)> =
        got.into_iter().map(|g| (g.0, g.1.unwrap_err().attempts)).collect();
    assert_eq!(attempts, [(vec![0], 3), (vec![1], 3)]);
}

#[tokio::test]
async fn a_row_failing_inside_a_call_is_retried_alone() {
    // Row 1 raises in the 3-row call and on its own; its siblings keep the call's values.
    let user = || Fault::User { type_name: "E".into(), message: "m".into(), traceback: String::new() };
    let call = |rows: Vec<usize>, _: Option<Arc<Running>>| -> BoxFuture<'_, Answer<Vec<usize>>> {
        let bad = rows.iter().position(|r| *r == 1).map(|i| (i, user()));
        Box::pin(async move { Ok((rows, bad.into_iter().collect())) })
    };
    let got = attempt(vec![vec![0, 1, 2]], &tries(&policy(2), &Limit::new(4), &call)).await;
    let got: Vec<_> = got.into_iter().map(|g| (g.0, g.1.map_err(|f| f.attempts))).collect();
    assert_eq!(got, [(vec![0, 1, 2], Ok(vec![0, 1, 2])), (vec![1], Err(2))], "later entries win");
}

#[tokio::test]
async fn a_timeout_in_a_call_of_rows_calls_each_row_alone() {
    // A call of rows runs over its timeout: no halving (each level would wait out a timeout again).
    let calls = Mutex::new(vec![]);
    let call = |rows: Vec<usize>, _: Option<Arc<Running>>| -> BoxFuture<'_, Answer<()>> {
        calls.lock().unwrap().push(rows.clone());
        let slow = rows.len() > 1;
        Box::pin(async move {
            match slow {
                true => Err(timed_out(Duration::from_secs(1))),
                false => Ok((tokio::time::sleep(Duration::from_millis(30)).await, vec![])), // not quick
            }
        })
    };
    let limit = Limit::new(4);
    limit.timed(1, Duration::ZERO);
    (limit.timed(2, Duration::ZERO), assert_eq!(limit.rows(), 4, "quick full calls double"));
    let got = attempt(vec![vec![0, 1, 2, 3]], &tries(&policy(2), &limit, &call)).await;
    assert!(got.iter().all(|g| g.0.len() == 1 && g.1.is_ok()), "{got:?}");
    assert_eq!(calls.into_inner().unwrap().len(), 5, "the call, then a call per row");
    assert_eq!(limit.rows(), 1, "rows per call start over");
}

#[tokio::test]
async fn ordered_says_when_it_is_idle_without_taking_its_tasks() {
    let (mut order, (go, held)) = (Ordered::new(4), oneshot::channel::<()>());
    order.spawn(order.permit().await, async { held.await.map_err(|e| Error::Failed(e.to_string())) }, |()| {
        Box::pin(async { Ok(()) })
    });
    let waited = tokio::time::timeout(std::time::Duration::from_millis(50), order.idle()).await;
    assert!(waited.is_err(), "a task still runs; the wait is dropped (cancel-safe)");
    go.send(()).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(5), order.idle()).await.expect("idle once it ends");
    order.reap(true).await.unwrap();
}

#[tokio::test]
async fn a_held_task_holds_back_only_its_release_not_later_work() {
    let (mut order, (go, held)) = (Ordered::new(2), oneshot::channel::<()>());
    order.spawn(order.permit().await, async { held.await.map_err(|e| Error::Failed(e.to_string())) }, |()| {
        Box::pin(async { Ok(()) })
    });
    let (worked, released) = (Arc::new(Mutex::new(0)), Arc::new(Mutex::new(0)));
    for _ in 0..6 {
        let (w, r) = (worked.clone(), released.clone());
        let permit = tokio::time::timeout(std::time::Duration::from_secs(5), order.permit()).await;
        let work = async move {
            *w.lock().unwrap() += 1;
            Ok(())
        };
        order.spawn(permit.expect("room past the held task"), work, move |()| {
            Box::pin(async move {
                *r.lock().unwrap() += 1;
                Ok(())
            })
        });
    }
    let all = async {
        while *worked.lock().unwrap() < 6 {
            tokio::task::yield_now().await
        }
    };
    tokio::time::timeout(std::time::Duration::from_secs(5), all).await.expect("later work runs");
    assert_eq!(*released.lock().unwrap(), 0, "and releases behind the held task");
    go.send(()).unwrap();
    order.reap(true).await.unwrap();
    assert_eq!(*released.lock().unwrap(), 6);
}

#[tokio::test]
async fn a_call_failing_mid_way_keeps_its_answered_rows_and_hands_the_rest() {
    // Row 0 answers, row 1 runs out of time: row 1 has spent an attempt, rows 2 and 3 go alone.
    let calls = Mutex::new(vec![]);
    let call = |rows: Vec<usize>, run: Option<Arc<Running>>| -> BoxFuture<'_, Answer<usize>> {
        calls.lock().unwrap().push(rows.clone());
        Box::pin(async move {
            let Some(r) = run.filter(|_| rows.len() > 1) else { return Ok((1, vec![])) };
            let n = r.gave(2);
            Ok((n, vec![(1, timed_out(Duration::from_secs(1)))]))
        })
    };
    let (p, limit) = (policy(2), Limit::new(4));
    let t = Tries { policy: &p, limit: &limit, call: &call, done: &ignore::<usize>, handoff: true };
    let mut got: Vec<_> =
        attempt(vec![vec![0, 1, 2, 3]], &t).await.into_iter().map(|g| (g.0, g.1.is_ok())).collect();
    got.sort();
    assert_eq!(got, [(vec![0, 1], true), (vec![1], true), (vec![2], true), (vec![3], true)]);
    let mut calls = calls.into_inner().unwrap();
    calls.sort();
    assert_eq!(calls, [vec![0, 1, 2, 3], vec![1], vec![2], vec![3]], "no answered row runs again");
}

#[tokio::test]
async fn a_call_queued_behind_a_slow_row_gives_up_every_row_to_a_call_of_its_own() {
    // Its worker's turn did not come (a row before it hangs): it gave up from row 0, and ran none.
    let calls = Mutex::new(vec![]);
    let call = |rows: Vec<usize>, run: Option<Arc<Running>>| -> BoxFuture<'_, Answer<usize>> {
        let first = {
            let mut calls = calls.lock().unwrap();
            calls.push(rows.clone());
            calls.len() == 1
        };
        Box::pin(
            async move { Ok((if first { run.expect("one row hands off too").gave(0) } else { 1 }, vec![])) },
        )
    };
    let (p, limit) = (policy(2), Limit::new(4));
    let t = Tries { policy: &p, limit: &limit, call: &call, done: &ignore::<usize>, handoff: true };
    let got: Vec<_> = attempt(vec![vec![7]], &t).await.into_iter().map(|g| (g.0, g.1.is_ok())).collect();
    assert_eq!(
        (got, calls.into_inner().unwrap()),
        (vec![(vec![], true), (vec![7], true)], vec![vec![7], vec![7]])
    );
}

#[tokio::test]
async fn a_row_op_retries_failed_rows_together_and_never_splits_a_raised_call() {
    // A call raising outside its rows (the op fails to load) fails every row the same way, and
    // rows raising inside a call fail alike: halving or one call per row would make about 2n calls.
    let user = || Fault::User { type_name: "E".into(), message: "m".into(), traceback: String::new() };
    let seen = Mutex::new(vec![]);
    let call = |rows: Vec<usize>, _: Option<Arc<Running>>| -> BoxFuture<'_, Answer<Vec<usize>>> {
        seen.lock().unwrap().push(rows.clone());
        let bad = rows.iter().enumerate().filter(|(_, r)| **r % 2 == 1).map(|(i, _)| (i, user())).collect();
        let got = if rows[0] >= 100 { Err(user()) } else { Ok((rows, bad)) };
        Box::pin(async move { got })
    };
    let (policy, limit) = (policy(3), Limit::new(4));
    let t = Tries { handoff: true, ..tries(&policy, &limit, &call) };
    let got = attempt(vec![(0..8).collect(), (100..108).collect()], &t).await;
    let failed = |r: &Vec<usize>| {
        got.iter().filter(|g| g.0 == *r).any(|g| g.1.as_ref().is_err_and(|f| f.attempts == 3))
    };
    assert!((100..108).chain([1, 3, 5, 7]).all(|r| failed(&vec![r])), "{got:?}");
    let mut seen = seen.into_inner().unwrap();
    seen.sort();
    let want: Vec<Vec<usize>> = [vec![0, 1, 2, 3, 4, 5, 6, 7], vec![1, 3, 5, 7], vec![1, 3, 5, 7]]
        .into_iter()
        .chain(std::iter::repeat_n((100..108).collect(), 3))
        .collect();
    assert_eq!(seen, want, "3 attempts of each call, the failed rows together");
}

/// A worker link serving calls of several rows like the Python worker: it runs each row of its
/// call in order and answers it at once; the row with x = 1 takes 400 ms. With `gives`, it gives
/// up the rows after that one (`Msg::Gave`) 200 ms in. `ran` hears each call's rows as it runs them.
async fn rows_worker(ran: Arc<Mutex<Vec<Vec<i64>>>>, gives: bool) -> fg_link::Link {
    use arrow_array::{ArrayRef, Int64Array, RecordBatch, cast::AsArray, types::Int64Type};
    use fg_model::wire::Msg;
    let (node, w) = fg_link::pair(fg_link::Carrier::Mem(Default::default())).await.unwrap();
    tokio::spawn(async move {
        while let Some(s) = w.accept().await {
            let ran = ran.clone();
            tokio::spawn(async move {
                let Ok(Some(Msg::Call(c))) = s.recv().await else { return };
                let at = ran.lock().unwrap().len();
                ran.lock().unwrap().push(vec![]);
                let xs = c.args.column(0).as_primitive::<Int64Type>().values().to_vec();
                for (i, &x) in xs.iter().enumerate() {
                    let slow = x == 1 && i + 1 < xs.len();
                    if slow {
                        tokio::time::sleep(Duration::from_millis(200)).await;
                        if gives {
                            drop(s.send(Msg::Gave(i as u64 + 1)).await);
                        }
                        tokio::time::sleep(Duration::from_millis(200)).await;
                    }
                    ran.lock().unwrap()[at].push(x);
                    let y: ArrayRef = Arc::new(Int64Array::from(vec![2 * x]));
                    drop(s.send(Msg::Batch(RecordBatch::try_from_iter([("value", y)]).unwrap())).await);
                    if slow && gives {
                        break;
                    }
                }
                drop(s.send(Msg::Mark(fg_model::wire::Mark::End)).await);
            });
        }
    });
    node
}

/// The calls `rows_worker` ran over x = 1, 2, 4 (x = 1 slow) in calls of up to 4 rows, sorted.
async fn ran_calls(gives: bool) -> Vec<Vec<i64>> {
    use arrow_array::cast::AsArray;
    let ran = Arc::new(Mutex::new(vec![]));
    let (st, input) = crate::cell::tests::rows(&[(5, 0, 1), (5, 1, 2), (5, 2, 4)]);
    let store = crate::engine::tests::store();
    let d = crate::engine::tests::column(st, vec![rows_worker(ran.clone(), gives).await], store);
    (0..2).for_each(|_| d.limit.timed(4, Duration::ZERO)); // calls of 4 rows
    let done = d.compute(input, (&Default::default(), &Default::default())).await.unwrap();
    let y = done.batch.column_by_name("y").unwrap().as_primitive::<arrow_array::types::Int64Type>();
    assert_eq!(y.values(), &[2, 4, 8], "every row has its value");
    let mut ran = ran.lock().unwrap().clone();
    ran.sort();
    ran
}

#[tokio::test(flavor = "multi_thread")]
async fn a_slow_row_never_makes_the_rows_after_it_run_twice() {
    // The worker runs every row of its call it never gave up: the node hands none on its own.
    assert_eq!(ran_calls(false).await, [vec![1, 2, 4]], "each row runs once, in its call");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_rows_a_worker_gave_up_behind_a_slow_row_go_to_calls_of_their_own() {
    assert_eq!(ran_calls(true).await, [vec![1], vec![2], vec![4]], "each row runs once");
}
