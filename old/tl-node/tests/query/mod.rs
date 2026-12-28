use super::*;
use arrow_schema::Schema;
use futures::TryStreamExt;
use std::{sync::Arc, time::Duration};
use tokio::sync::oneshot;

#[tokio::test]
async fn sql_worker_is_lazy_and_client_drop_cancels_pending_input() -> Result<()> {
    let schema = Arc::new(Schema::empty());
    let (active, mut task) = oneshot::channel();
    let (release, mut dropped) = oneshot::channel::<()>();
    let page = RecordBatch::new_empty(schema.clone());
    let stream = stream::once(async move {
        active.send(tokio::task::try_id()).unwrap();
        Ok(page)
    })
    .chain(stream::once(async move {
        let _hold = release;
        std::future::pending().await
    }));
    let mut output = deliver(Batches::new(schema, stream));
    assert!(matches!(task.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
    assert!(output.try_next().await?.is_some());
    let worker = task.await.unwrap().expect("SQL on caller");
    assert_ne!(Some(worker), tokio::task::try_id());
    assert!(matches!(dropped.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
    drop(output);
    assert!(tokio::time::timeout(Duration::from_secs(1), dropped).await.expect("SQL worker leaked").is_err());
    Ok(())
}

#[tokio::test]
async fn sql_worker_lost_before_eof_is_an_error() {
    let schema = Arc::new(Schema::empty());
    let (output, rx) = mpsc::channel(1);
    drop(output);
    let mut stream = Batches::new(schema, receive(rx));
    let failure = stream.try_next().await.unwrap_err();
    assert!(failure.to_string().contains("SQL worker stopped before EOF"));
    assert!(stream.next().await.is_none());
}

#[test]
fn interactive_spills_leave_compute_scratch_available() {
    let mut capacity =
        tl_job::Capacity { cpu_millis: 4000, ram_bytes: 2 << 30, disk_bytes: 1 << 30, ..Default::default() };
    assert_eq!(spill(&capacity), 0);
    capacity.disk_bytes = 3 << 30;
    assert_eq!(spill(&capacity), 1 << 30);
    capacity.disk_bytes = 40 << 30;
    assert_eq!(spill(&capacity), 2 << 30);
}
