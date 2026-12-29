use super::*;
use arrow_array::{ArrayRef, Int64Array};
use datafusion::execution::{
    memory_pool::{GreedyMemoryPool, MemoryPool},
    runtime_env::RuntimeEnvBuilder,
};

const PAGES: i64 = 100;

/// `readers` scans of `PAGES` pages, with a pool that shows what they hold.
fn open(readers: usize) -> (Vec<Input>, Arc<dyn MemoryPool>) {
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1 << 20));
    let env = RuntimeEnvBuilder::new().with_memory_pool(pool.clone()).build_arc().unwrap();
    let ctx = TaskContext::default().with_runtime(env);
    let page = |n| RecordBatch::try_from_iter([("n", Arc::new(Int64Array::from(vec![n; 64])) as ArrayRef)]);
    let mut pipeline = Pipeline::new(stream::iter(0..PAGES).map(move |n| page(n).map_err(runtime)).boxed());
    (0..readers).for_each(|_| pipeline.register(&[0]));
    ((0..readers).map(|_| pipeline.open(&ctx).unwrap().0).collect(), pool)
}

async fn rest(input: Input) -> usize {
    input.try_fold(0, |n, _| async move { Ok(n + 1) }).await.unwrap()
}

#[tokio::test]
async fn every_reader_gets_every_batch() {
    let (inputs, pool) = open(3);
    let mut inputs = inputs.into_iter();
    assert_eq!(rest(inputs.next().unwrap()).await, 100);
    let full = pool.reserved();
    let mut second = inputs.next().unwrap();
    assert!(second.try_next().await.unwrap().is_some());
    assert_eq!(pool.reserved(), full, "the third reader still needs each batch");
    assert_eq!(rest(inputs.next().unwrap()).await, 100);
    assert_eq!(rest(second).await, 99);
    assert_eq!(pool.reserved(), 0);
}

#[tokio::test]
async fn a_dropped_reader_holds_nothing_back() {
    for taken in [0, 1, 5] {
        let (mut inputs, pool) = open(2);
        let mut short = inputs.pop().unwrap();
        let mut long = inputs.pop().unwrap();
        for _ in 0..taken {
            assert!(short.try_next().await.unwrap().is_some());
        }
        assert!(taken == 0 || pool.reserved() > 0);
        drop(short);
        // What the long reader has yet to see stays, and nothing joins it.
        let held = pool.reserved();
        for _ in 0..PAGES {
            assert!(long.try_next().await.unwrap().is_some());
            assert!(pool.reserved() <= held);
        }
        assert!(long.try_next().await.unwrap().is_none());
        assert_eq!(pool.reserved(), 0);
    }
    // A reader that fell behind frees its backlog at once.
    let (mut inputs, pool) = open(2);
    let slow = inputs.pop().unwrap();
    let mut fast = inputs.pop().unwrap();
    for _ in 0..50 {
        fast.try_next().await.unwrap();
    }
    assert!(pool.reserved() > 0);
    drop(slow);
    assert_eq!(pool.reserved(), 0);
    assert_eq!(rest(fast).await, 50);
}

#[tokio::test]
async fn a_reader_can_drop_while_another_waits_for_the_input() {
    let ctx = TaskContext::default();
    let (send, input) = futures::channel::mpsc::unbounded();
    let page = || RecordBatch::try_from_iter([("n", Arc::new(Int64Array::from(vec![1])) as ArrayRef)]);
    let mut pipeline = Pipeline::new(input.boxed());
    (0..2).for_each(|_| pipeline.register(&[0]));
    let (mut waiting, _) = pipeline.open(&ctx).unwrap();
    let (other, _) = pipeline.open(&ctx).unwrap();
    assert!(futures::poll!(waiting.next()).is_pending());
    drop(other);
    send.unbounded_send(page().map_err(runtime)).unwrap();
    drop(send);
    assert_eq!(rest(waiting).await, 1);
    assert_eq!(ctx.memory_pool().reserved(), 0);
}
