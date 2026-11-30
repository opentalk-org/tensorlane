use super::*;
use JobState::*;

fn end(ops: &[(u64, u64)]) -> Event {
    Event::End(ops.iter().map(|&(done, failed)| Count { done, failed }).collect())
}

#[tokio::test]
async fn job_state_machine() {
    let fail = || Event::Fail("worker lost".into());
    let cases = [
        (Queued, Event::Start, Running),
        (Running, end(&[(3, 0), (2, 0)]), Succeeded),
        (Running, end(&[]), Succeeded),
        (Running, end(&[(3, 1)]), Partial),
        (Running, end(&[(3, 0), (0, 2)]), Failed), // every row of one op failed
        (Running, fail(), Failed),
        (Queued, fail(), Failed),
        (Queued, Event::Cancel, Cancelled),
        (Running, Event::Cancel, Cancelled),
        (Succeeded, Event::Cancel, Succeeded), // terminal states stay
        (Cancelled, end(&[(1, 0)]), Cancelled),
        (Failed, Event::Start, Failed),
    ];
    for (from, event, to) in cases {
        assert_eq!(next(from, &event), to, "{from:?} on {event:?}");
    }
    // A record that cannot be stored fails the job, and `wait` says why.
    let jobs = Jobs::default();
    let (a, b) = (JobId(1), JobId(2));
    [a, b].into_iter().for_each(|j| jobs.begin(j));
    jobs.settle(a, Succeeded, Ok(()));
    jobs.settle(b, Succeeded, Err(fg_model::Error::Failed("disk full".into())));
    let (sa, sb) = (jobs.wait(a).await.unwrap(), jobs.wait(b).await.unwrap());
    assert_eq!((sa.state, sa.reason), (Succeeded, None));
    assert!(sb.state == Failed && sb.reason.unwrap().contains("disk full"));
    assert!(jobs.wait(JobId(9)).await.is_none(), "unknown here: the caller asks the catalog");
    // Waiting on a running job returns once it ends.
    let c = JobId(3);
    jobs.begin(c);
    let waiter = jobs.wait(c);
    jobs.settle(c, Partial, Ok(()));
    assert_eq!(waiter.await.unwrap().state, Partial);
    // A new host fails the jobs that a killed one left queued or running.
    let dir = tempfile::tempdir().unwrap();
    let catalog = Catalog::open(dir.path().join("c.sqlite").to_str().unwrap()).await.unwrap();
    catalog.put_job(&record(c, Running, Time(1))).await.unwrap();
    catalog.fail_unfinished().await.unwrap();
    assert_eq!(catalog.job(c).await.unwrap().unwrap().status, Failed);
}
