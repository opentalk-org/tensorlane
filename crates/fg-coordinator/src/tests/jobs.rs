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
    jobs.settle(a, Succeeded, None, Ok(()));
    jobs.settle(b, Succeeded, None, Err(fg_model::Error::Failed("disk full".into())));
    let (sa, sb) = (jobs.wait(a).await.unwrap(), jobs.wait(b).await.unwrap());
    assert_eq!((sa.state, sa.reason), (Succeeded, None));
    assert!(sb.state == Failed && sb.reason.unwrap().contains("disk full"));
    assert!(jobs.wait(JobId(9)).await.is_none(), "unknown here: the caller asks the catalog");
    // Waiting on a running job returns once it ends.
    let c = JobId(3);
    jobs.begin(c);
    let waiter = jobs.wait(c);
    jobs.settle(c, Partial, None, Ok(()));
    assert_eq!(waiter.await.unwrap().state, Partial);
    // A new host fails the jobs that a killed one left queued or running.
    let dir = tempfile::tempdir().unwrap();
    let catalog = Catalog::open(dir.path().join("c.sqlite").to_str().unwrap()).await.unwrap();
    catalog.put_job(&record(c, Running, Time(1))).await.unwrap();
    catalog.fail_unfinished().await.unwrap();
    assert_eq!(catalog.job(c).await.unwrap().unwrap().status, Failed);
}

#[tokio::test]
async fn failure_records_become_one_errors_change() {
    let s = fg_testkit::TempStore::default();
    let store = Store::new(std::sync::Arc::new(s.faults.clone()), &s.url).unwrap();
    let catalog = Catalog::open(s.dir.path().join("c.sqlite").to_str().unwrap()).await.unwrap();
    let blocks = crate::blocks::Blocks::new(catalog.clone());
    let (job, op) = (JobId(3), |_: JobId, c: &str| Some(format!("{c}_op")));
    let text =
        |v: &str| std::sync::Arc::new(arrow_array::StringArray::from(vec![v])) as arrow_array::ArrayRef;
    let columns = [
        ("_id", "r3"),
        ("column", "y"),
        ("error_type", "ValueError"),
        ("message", "x is 3"),
        ("traceback", "tb"),
    ];
    let records = arrow_array::RecordBatch::try_from_iter(columns.map(|(c, v)| (c, text(v)))).unwrap();
    let empty = records.slice(0, 0);
    assert!(errors(&store, &catalog, &blocks, &[(job, &empty)], op).await.unwrap().is_none());
    let change = errors(&store, &catalog, &blocks, &[(job, &records)], op).await.unwrap().unwrap();
    crate::round::commit_round(&store, &catalog, &blocks, &[change], Default::default()).await.unwrap();
    let q = "SELECT concat(job, ' ', op, ' ', message) FROM fg.errors";
    let got = fg_store::sql::query(&store, &catalog, q).await.unwrap();
    assert_eq!(
        got[0].column(0).as_any().downcast_ref::<arrow_array::StringArray>().unwrap().value(0),
        "job-3 y_op x is 3"
    );
}
