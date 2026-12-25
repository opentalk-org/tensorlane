use crate::{columns::*, tables::tables};
use arrow_array::{ArrayRef, Int64Array};
use std::{future::poll_fn, pin::pin, task::Poll};
use tl_core::Result;
use tl_owner::Owner;
use tl_storage::{Local, ObjectReader};

#[tokio::test]
async fn installed_columns_do_not_wait_for_an_unrelated_pack() -> Result<()> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("objects");
    let (objects, _) = Local::open(&path, 1, 64 << 20)?;
    let owner = Owner::create(dir.path().join("catalog"), objects.clone())?;
    let arrays = (0_i64..2049).map(|x| Arc::new(Int64Array::from(vec![x])) as ArrayRef).collect::<Vec<_>>();
    let mut leader = pin!(tables(&owner).persist_columns(&arrays));
    let mut early = pin!(tables(&owner).persist_columns(&arrays[..1]));
    let until = |expected| {
        if owner.traffic().puts == expected { Poll::Ready(()) } else { Poll::Pending }
    };
    let lock = std::fs::File::open(&path).unwrap();
    lock.lock().unwrap();
    poll_fn(|cx| {
        assert!(leader.as_mut().poll(cx).is_pending());
        until(1)
    })
    .await;
    assert!(futures::poll!(&mut early).is_pending());
    lock.unlock().unwrap();
    // With one transfer permit the list can only observe the completed install.
    // The catalog transaction stays pending until the next poll of the leader.
    assert_eq!(objects.list("", None, 1).await?.len(), 1);
    lock.lock().unwrap();
    poll_fn(|cx| {
        assert!(leader.as_mut().poll(cx).is_pending());
        until(2)
    })
    .await;
    let mut late = pin!(tables(&owner).persist_columns(&arrays[..1]));
    let a = futures::poll!(&mut early);
    let b = futures::poll!(&mut late);
    drop(lock);
    let Poll::Ready(a) = a else { panic!("first waiter still blocked on the second pack") };
    let Poll::Ready(b) = b else { panic!("new reader waited on an installed column") };
    let ids = leader.await?;
    assert_eq!(ids[..1], a?);
    assert_eq!(ids[..1], b?);
    assert_eq!(owner.traffic().puts, 2);
    Ok(())
}
