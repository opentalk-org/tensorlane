use super::*;
use std::sync::Arc;

fn spec(max_items: u32, max_cost: Option<f64>) -> BatchSpec {
    BatchSpec { max_items, max_cost, cost: None, max_wait_ms: 0 }
}

#[test]
fn packs_by_items_cost_and_wait() {
    assert_eq!(pack(5, 2, None, None), [vec![0, 1], vec![2, 3], vec![4]], "a row op: rows per call");
    assert_eq!(pack(5, 1, None, Some(&spec(2, None))), [vec![0, 1], vec![2, 3], vec![4]]);
    // Cheapest first; a call closes before it would pass max_cost (4 fits); a costly row goes alone.
    let cost = [5.0, 1.0, 9.0, 2.0, 1.0];
    let packed = pack(5, 1, Some(&cost), Some(&spec(10, Some(4.0))));
    assert_eq!(packed, [vec![1, 3, 4], vec![0], vec![2]]);
    let column = arrow_array::Int64Array::from(vec![Some(3), None]);
    assert_eq!(costs(&column).unwrap(), [3.0, 1.0], "a null costs 1");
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
    let call =
        || crate::stamp::call(&op, k, RecordBatch::new_empty(Arc::new(arrow_schema::Schema::empty())), &[]);
    let asked = std::time::Instant::now();
    let (wait, mut opened) = (Some(Duration::from_millis(20)), asked);
    let timed = exchange(&slots, call(), (wait, None, &mut opened), &mut |_| {}).await;
    assert!(matches!(timed, Err(Fault::User { .. })), "a timeout");
    assert!(opened > asked, "a call's time (`Limit::timed`) runs from its open stream, not its slot's start");
    assert!(slots.call(call()).await.is_err(), "the timed-out call's stuck worker takes no next call");
}

impl Limit {
    pub(crate) fn now(&self) -> usize {
        self.state.lock().unwrap().0
    }
}
#[test]
fn rows_per_call_double_at_each_cut_while_the_last_call_returned_quick() {
    let limit = Limit::new(4);
    assert_eq!((limit.cut(), limit.cut()), (1, 1), "no call returned yet");
    limit.timed(1, Duration::from_millis(20)); // quick, though its time per row fits only 1 row
    let cuts: Vec<usize> = (0..12).map(|_| limit.cut()).collect();
    assert_eq!(cuts, [1, 2, 4, 8, 16, 32, 64, 128, 256, 512, 1024, 2048], "no wait for a return per size");
    limit.timed(2048, QUICK * 2);
    assert_eq!((limit.cut(), limit.cut()), (4096, 4096), "a call past quick stops the growth");
    (0..20).for_each(|_| limit.timed(1, Duration::ZERO));
    assert_eq!(limit.rows(), 65536, "quick calls grow past 1024 rows (calls of 1 ms ran 10 ms apart)");
}

#[test]
fn a_call_holds_at_most_call_bytes_of_its_input() {
    use arrow_array::{ArrayRef, BinaryArray, Int64Array, RecordBatch};
    let ints: ArrayRef = Arc::new(Int64Array::from_iter_values(0..8192));
    let small = RecordBatch::try_from_iter([("x", ints)]).unwrap();
    assert!(super::fit(&small) >= 65536, "small rows: the time bound decides");
    let big: ArrayRef = Arc::new(BinaryArray::from_iter_values((0..8).map(|_| vec![0u8; 15 << 20])));
    let big = RecordBatch::try_from_iter([("x", big)]).unwrap();
    assert_eq!(super::fit(&big), 4, "15 MiB rows: 4 in 64 MiB");
    let huge: ArrayRef = Arc::new(BinaryArray::from_iter_values([vec![0u8; 80 << 20]]));
    assert_eq!(super::fit(&RecordBatch::try_from_iter([("x", huge)]).unwrap()), 1, "a row is a call");
}

#[test]
fn oom_caps_later_batch_sizes() {
    let limit = Limit::new(4);
    assert_eq!(limit.cap(), usize::MAX);
    limit.oom_at(32);
    assert_eq!(limit.cap(), 16);
    limit.oom_at(16);
    assert_eq!(limit.cap(), 8);
    limit.oom_at(32);
    assert_eq!(limit.cap(), 8, "a larger OOM never raises the learned ceiling");
}
