use super::*;

fn check<R: Record + PartialEq + std::fmt::Debug>(r: R) {
    assert_eq!(R::from_row(r.to_row()).unwrap(), r);
}

#[test]
fn record_macro_generates_ddl_and_codec() {
    assert_eq!(ddl(Backend::Sqlite), include_str!("testdata/sqlite.sql"));
    let postgres = include_str!("testdata/postgres.sql");
    assert_eq!(ddl(Backend::Postgres), postgres);
    let t = Time(1_700_000_000_000_000);
    let job = Job {
        id: JobId(3),
        name: Some("train".into()),
        status: JobState::Partial,
        submitted: t,
        started: None,
        finished: Some(t),
        git_commit: None,
        git_dirty_hash: None,
        bundle: Some(Key([1; 16])),
        client_host: None,
        pinned: true,
    };
    check(job.clone());
    check(Table {
        id: TableId(1),
        name: "t".into(),
        kind: TableKind::Editable,
        defined: t,
    });
    check(Head {
        table_id: TableId(1),
        version: 4,
    });
    check(Version {
        table_id: TableId(1),
        version: 4,
        job: None,
        committed: t,
        rows: 2,
    });
    check(Recipe {
        table_id: TableId(1),
        column_name: "y".into(),
        op_key: Key([2; 16]),
        job: Some(JobId(3)),
        defined: t,
    });
    for s in "queued running succeeded partial failed cancelled".split(' ') {
        assert_eq!(s.parse::<JobState>().unwrap().as_str(), s);
    }
    for (i, bad) in [(2, Value::Text("done".into())), (0, Value::Null)] {
        let mut row = job.to_row();
        row[i] = bad;
        assert!(Job::from_row(row).is_err(), "{i}");
    }
    assert!(Job::from_row(vec![]).is_err(), "column count");
}
